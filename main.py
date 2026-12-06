import asyncio
import hashlib
import hmac
import json
import logging
import os
import random
import re
import time
import urllib.parse
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse

from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import (BotCommand, InlineKeyboardButton, InlineKeyboardMarkup,
                           MenuButtonWebApp, Message, URLInputFile, WebAppInfo)

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("giftrad")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PORT = int(os.getenv("PORT", "8000"))
APP_URL = (os.getenv("APP_URL") or os.getenv("RENDER_EXTERNAL_URL")
           or f"http://localhost:{PORT}").rstrip("/")
GETGEMS_API_KEY = os.getenv("GETGEMS_API_KEY", "").strip()
GIFT_COLLECTIONS = [c.strip() for c in os.getenv("GIFT_COLLECTIONS", "").split(",") if c.strip()]
POLL_SECONDS = max(4, int(os.getenv("POLL_SECONDS", "6")))
FEED_MAXLEN = 400
ALERT_TTL = 3600

GQL_HTTP = "https://getgems.io"
REST_HTTP = "https://getgems.io"

STATE: Dict[str, Any] = {
    "items": deque(maxlen=FEED_MAXLEN),
    "floors": {},
    "status": {"source": "starting", "last_ok": None, "errors": 0, "events": 0},
    "started_at": time.time(),
}
USER_FILTERS: Dict[int, Dict[str, Any]] = {}
ALERTED: Dict[Tuple[int, str], float] = {}
ALERT_QUEUE: "asyncio.Queue" = asyncio.Queue()
SEEN_IDS: Dict[str, float] = {}
COLLECTION_QUEUE: deque = deque(maxlen=300)
SESSION: Optional[aiohttp.ClientSession] = None
BOT_OBJ: Optional[Bot] = None

FILTERS_FILE = Path(__file__).with_name("filters.json")

def default_filters() -> Dict[str, Any]:
    return {"collection": "", "model": "", "backdrop": "",
            "max_price": 0.0, "min_profit": 0.0, "upgraded_only": True}

def load_filters() -> None:
    try:
        if FILTERS_FILE.exists():
            raw = json.loads(FILTERS_FILE.read_text(encoding="utf-8"))
            for k, v in raw.items():
                USER_FILTERS[int(k)] = {**default_filters(), **(v or {})}
            log.info("Загружено фильтров: %d", len(USER_FILTERS))
    except Exception as e:
        log.warning("Не удалось загрузить filters.json: %s", e)

def save_filters() -> None:
    try:
        FILTERS_FILE.write_text(json.dumps({str(k): v for k, v in USER_FILTERS.items()},
                                           ensure_ascii=False), encoding="utf-8")
    except Exception as e:
        log.warning("Не удалось сохранить filters.json: %s", e)

def get_session() -> aiohttp.ClientSession:
    global SESSION
    if SESSION is None or SESSION.closed:
        SESSION = aiohttp.ClientSession(headers={
            "User-Agent": "GiftRadar/1.0 (+free)", "Accept": "application/json"})
    return SESSION

_RL_LOCK = asyncio.Lock()
_LAST_REQ = 0.0

async def rl_wait(min_interval: float = 1.2) -> None:
    global _LAST_REQ
    async with _RL_LOCK:
        now = time.monotonic()
        wait = min_interval - (now - _LAST_REQ)
        if wait > 0:
            await asyncio.sleep(wait)
        _LAST_REQ = time.monotonic()

async def fetch_json(url: str, method: str = "GET", params: Optional[dict] = None,
                     json_data: Optional[dict] = None,
                     headers: Optional[dict] = None, timeout: int = 20) -> Any:
    last: Optional[Exception] = None
    for attempt in range(4):
        try:
            if "getgems.io" in url:
                await rl_wait()
            async with get_session().request(
                    method, url, params=params, json=json_data, headers=headers,
                    timeout=aiohttp.ClientTimeout(total=timeout)) as r:
                if r.status == 429:
                    ra = float(r.headers.get("Retry-After", "3") or 3)
                    await asyncio.sleep(min(ra, 30) + random.random())
                    continue
                if r.status in (502, 503, 504):
                    raise aiohttp.ClientConnectionError(f"HTTP {r.status}")
                txt = (await r.text()).strip()
                return json.loads(txt) if txt else {}
        except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError) as e:
            last = e
            await asyncio.sleep((1.6 ** attempt) + random.random())
    raise last or RuntimeError("fetch failed: " + url)

INTROSPECTION_QUERY = """
query IntrospectionQuery {
  __schema {
    queryType { name }
    types {
      kind name
      enumValues { name }
      fields { name args { name type { ...TypeRef } } type { ...TypeRef } }
    }
  }
}
fragment TypeRef on __Type {
  kind name
  ofType { kind name ofType { kind name ofType { kind name ofType { kind name
  ofType { kind name ofType { kind name ofType { kind name } } } } } } }
}
"""

SCHEMA: Dict[str, Any] = {"fetched": 0.0, "fields": [], "types": {}}

async def gql(query: str, variables: Optional[dict] = None) -> Dict[str, Any]:
    payload: Dict[str, Any] = {"query": query}
    if variables:
        payload["variables"] = variables
    data = await fetch_json(GQL_HTTP, method="POST", json_data=payload)
    if isinstance(data, dict) and data.get("errors"):
        raise RuntimeError("GraphQL errors: " + str(data["errors"])[:300])
    return (data or {}).get("data") or {}

async def ensure_schema(force: bool = False) -> None:
    if not force and SCHEMA["fields"] and time.time() - SCHEMA["fetched"] < 21600:
        return
    data = await gql(INTROSPECTION_QUERY)
    sch = data.get("__schema") or {}
    SCHEMA["types"] = {t["name"]: t for t in (sch.get("types") or []) if t.get("name")}
    qt = sch.get("queryType") or {}
    SCHEMA["fields"] = (SCHEMA["types"].get(qt.get("name", ""), {}) or {}).get("fields") or []
    SCHEMA["fetched"] = time.time()
    log.info("GraphQL схема обновлена: полей=%d", len(SCHEMA["fields"]))

def _unwrap(ref: Optional[dict]) -> dict:
    while isinstance(ref, dict) and ref.get("ofType"):
        ref = ref["ofType"]
    return ref or {}

def _type_name(ref: Optional[dict]) -> str:
    return _unwrap(ref).get("name", "")

def _print_type(ref: dict) -> str:
    if not isinstance(ref, dict) or not ref:
        return "String"
    k = ref.get("kind")
    if k == "NON_NULL":
        return _print_type(ref.get("ofType") or {}) + "!"
    if k == "LIST":
        return "[" + _print_type(ref.get("ofType") or {}) + "]"
    return ref.get("name", "String")

def build_selection(type_map: Dict[str, dict], ref: dict,
                    path: frozenset = frozenset(), depth: int = 0) -> str:
    named = _unwrap(ref)
    if named.get("kind") in ("SCALAR", "ENUM"):
        return ""
    t = type_map.get(named.get("name", ""), {}) or {}
    if t.get("kind") not in ("OBJECT", "INTERFACE"):
        return ""
    if named.get("name") in path or depth >= 4:
        return ""
    path = path | {named.get("name", "")}
    parts: List[str] = []
    for f in t.get("fields") or []:
        fn = f.get("name", "")
        if not fn or fn.startswith("__"):
            continue
        if any((a.get("type") or {}).get("kind") == "NON_NULL" for a in (f.get("args") or [])):
            continue
        fk = _unwrap(f.get("type")).get("kind")
        if fk in ("SCALAR", "ENUM"):
            parts.append(fn)
        else:
            sub = build_selection(type_map, f.get("type") or {}, path, depth + 1)
            if sub:
                parts.append(fn + " " + sub)
    return "{ " + " ".join(parts) + " }" if parts else ""

def iter_fields(patterns: List[str]):
    seen = set()
    for pat in patterns:
        rx = re.compile(pat, re.I)
        for f in SCHEMA["fields"]:
            name = f.get("name", "")
            if name not in seen and rx.search(name):
                seen.add(name)
                yield f

def build_query(field: dict, arg_values: Dict[str, Any]) -> Tuple[Optional[str], dict]:
    defs, uses, variables = [], [], {}
    for a in field.get("args") or []:
        an = a.get("name", "")
        if an in arg_values and arg_values[an] is not None:
            defs.append(f"${an}: {_print_type(a.get('type') or {})}")
            uses.append(f"{an}: ${an}")
            variables[an] = arg_values[an]
        elif (a.get("type") or {}).get("kind") == "NON_NULL":
            return None, {}
    sel = build_selection(SCHEMA["types"], field.get("type") or {})
    if not sel:
        return None, {}
    head = "query AutoQuery"
    if defs:
        head += "(" + ", ".join(defs) + ")"
    body = field.get("name", "") + ("(" + ", ".join(uses) + ")" if uses else "")
    return f"{head} {{ {body} {sel} }}", variables

def extract_rows(obj: Any) -> List[dict]:
    if isinstance(obj, list):
        return [x for x in obj if isinstance(x, dict)]
    if isinstance(obj, dict):
        for k in ("items", "events", "nodes", "results", "edges", "data", "history", "list"):
            v = obj.get(k)
            if isinstance(v, list):
                if k == "edges":
                    return [e.get("node", {}) for e in v if isinstance(e, dict)]
                return [x for x in v if isinstance(x, dict)]
        return [obj]
    return []

def first_dict(*ds: Any) -> dict:
    for d in ds:
        if isinstance(d, dict) and d:
            return d
    return {}

def get_attr(attrs: Any, *names: str) -> str:
    low = [n.lower() for n in names]
    if isinstance(attrs, dict):
        for n in low:
            if n in attrs:
                return str(attrs[n])
    if isinstance(attrs, list):
        for a in attrs:
            if not isinstance(a, dict):
                continue
            k = str(a.get("traitType") or a.get("trait_type") or a.get("type")
          
