
"""
Gift Radar — бесплатный радар улучшенных NFT-подарков Telegram и выгодных лотов на TON.
Стек: aiogram 3 (бот) + FastAPI/uvicorn (веб + Mini App) + aiohttp (парсер).
Источники данных (только бесплатные): GetGems Public REST API (опциональный бесплатный ключ)
и публичный GraphQL GetGems (самонастраивается через интроспекцию схемы).
0 рублей затрат, без платных БД и ключей.
"""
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
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import (InlineKeyboardButton, InlineKeyboardMarkup, MenuButtonWebApp,
                           Message, URLInputFile, WebAppInfo)

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("giftrad")

# ============================== КОНФИГУРАЦИЯ ==============================
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PORT = int(os.getenv("PORT", "8000"))
APP_URL = (os.getenv("APP_URL") or os.getenv("RENDER_EXTERNAL_URL")
           or f"http://localhost:{PORT}").rstrip("/")
GETGEMS_API_KEY = os.getenv("GETGEMS_API_KEY", "").strip()  # опционально: бесплатный ключ с getgems.io/public-api
GIFT_COLLECTIONS = [c.strip() for c in os.getenv("GIFT_COLLECTIONS", "").split(",") if c.strip()]
POLL_SECONDS = max(4, int(os.getenv("POLL_SECONDS", "6")))       # частота опроса истории
FEED_MAXLEN = 400
ALERT_TTL = 3600                                                  # дедупликация алертов, сек

GQL_HTTP = "https://api.getgems.io/graphql"
REST_HTTP = "https://api.getgems.io/public-api/v1"

# ============================== СОСТОЯНИЕ ==============================
STATE: Dict[str, Any] = {
    "items": deque(maxlen=FEED_MAXLEN),   # последние подарки для ленты
    "floors": {},                          # "collection|model" -> floor TON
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

# ============================== HTTP-СЛОЙ: РЕТРАИ + ЛИМИТЕР ==============================
def get_session() -> aiohttp.ClientSession:
    global SESSION
    if SESSION is None or SESSION.closed:
        SESSION = aiohttp.ClientSession(headers={
            "User-Agent": "GiftRadar/1.0 (+free)", "Accept": "application/json"})
    return SESSION

_RL_LOCK = asyncio.Lock()
_LAST_REQ = 0.0

async def rl_wait(min_interval: float = 1.2) -> None:
    """Глобальный rate-limiter под лимит GetGems (400 запросов / 5 мин)."""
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

# ============================== GRAPHQL: ИНТРОСПЕКЦИЯ ==============================
# Запрос полной интроспекции (стандартный). Схема кэшируется 6 часов —
# код сам адаптируется к переименованиям полей GetGems.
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

# ---------- утилиты интроспекции ----------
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
    """Строит selection set только из скалярных полей (глубина до 4, без циклов)."""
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
            continue  # поле требует обязательных аргументов — пропускаем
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
    """Подставляем только известные аргументы; если у поля есть незаполненные
    обязательные аргументы — операция недоступна."""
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

# ============================== НОРМАЛИЗАЦИЯ ДАННЫХ ==============================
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
                    or a.get("key") or a.get("name") or "").lower()
            if k in low:
                return str(a.get("value"))
    return ""

def to_ton(v: Any) -> float:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return 0.0
    return f / 1e9 if abs(f) >= 1e6 else f   # наноTON -> TON

def parse_ts(v: Any) -> float:
    if v is None:
        return time.time()
    if isinstance(v, (int, float)):
        return float(v) if v > 1e12 else (float(v) if v > 1e9 else time.time())
    s = str(v).strip()
    for fmt in ("%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ",
                "%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=timezone.utc).timestamp()
        except ValueError:
            pass
    try:
        return float(s)
    except ValueError:
        return time.time()

def normalize_event(e: dict) -> Dict[str, Any]:
    td = first_dict(e.get("typeData"), e.get("type_data"))
    nft = first_dict(e.get("nft"), e.get("item"), e.get("token"),
                     td.get("nft"), td.get("item"), e)
    sale = first_dict(e.get("sale"), nft.get("sale"), td.get("sale"))
    attrs = nft.get("attributes") or e.get("attributes") or td.get("attributes")
    model = get_attr(attrs, "Model", "Модель", "model")
    backdrop = get_attr(attrs, "Backdrop", "Background", "Фон", "backdrop", "background")
    name = str(nft.get("name") or e.get("name") or "NFT Gift")
    m = re.search(r"#(\d+)", name)
    ev_type = str(e.get("type") or e.get("eventType") or e.get("event") or td.get("type") or "")
    price = 0.0
    for k in ("fullPrice", "price", "minBid", "lastBidAmount", "amount", "value"):
        if k in sale and sale[k] not in (None, ""):
            price = to_ton(sale[k])
            break
    coll = nft.get("collection")
    if isinstance(coll, dict):
        collection = str(coll.get("address") or coll.get("name") or "")
    else:
        collection = str(nft.get("collectionAddress") or coll
                         or e.get("collectionAddress") or e.get("collection") or "")
    address = str(nft.get("address") or e.get("address") or e.get("nftAddress")
                  or td.get("address") or "")
    image = str(nft.get("image") or nft.get("preview") or nft.get("imageUrl")
                or nft.get("image_url") or "")
    ts = parse_ts(e.get("createdAt") or e.get("updatedAt") or e.get("timestamp")
                  or e.get("time") or td.get("createdAt"))
    upgraded = ("upgrade" in (ev_type + " " + name).lower()
                or get_attr(attrs, "Upgrade", "Upgraded", "Улучшен").lower() in ("1", "true", "yes"))
    return {"id": address or f"{name}-{ts:.0f}", "name": name, "model": model,
            "backdrop": backdrop, "number": m.group(1) if m else "", "type": ev_type,
            "ts": ts, "price": price, "address": address, "collection": collection,
            "image": image, "upgraded": upgraded, "listed": bool(sale)}

def floor_key(collection: str, model: str) -> str:
    return f"{collection or '?'}|{model}"

def floor_for(item: Dict[str, Any]) -> Optional[float]:
    if item.get("model"):
        fk = floor_key(item.get("collection", ""), item["model"])
        if fk in STATE["floors"]:
            return STATE["floors"][fk]
        if item["model"] in STATE["floors"]:
            return STATE["floors"][item["model"]]
    return None

# ============================== ИСТОЧНИКИ ДАННЫХ ==============================
HISTORY_PATTERNS = [r"history.*gift", r"gift.*history", r"nfts?.*history",
                    r"history", r"events?", r"activity", r"feed"]
ONSALE_PATTERNS = [r"on.?sale", r"sale", r"listed", r"market"]

def _types_arg_fill(field: dict) -> Optional[List[str]]:
    """Если у поля есть аргумент types с enum — подбираем валидные значения."""
    for a in field.get("args") or []:
        if a.get("name") == "types":
            enum_name = _type_name(a.get("type"))
            vals = {v["name"] for v in (SCHEMA["types"].get(enum_name, {}) or {}).get("enumValues") or []}
            want = {"putUpForSale", "putUpForAuction", "putUpForFixedPrice", "mint",
                    "giftUpgrade", "upgrade", "upgraded", "sale", "auctionBid", "listing"}
            return sorted(want & vals) or None
    return None

async def fetch_history_rest(cursor: Optional[str]) -> Tuple[List[dict], Optional[str]]:
    params: Dict[str, Any] = {"limit": 30, "reverse": "true"}
    if cursor:
        params["after"] = cursor
    j = await fetch_json(REST_HTTP + "/nfts/history/gifts", params=params,
                         headers={"Authorization": GETGEMS_API_KEY})
    resp = (j or {}).get("response") or {}
    items = [normalize_event(x) for x in (resp.get("items") or []) if isinstance(x, dict)]
    return items, resp.get("cursor") or cursor

async def fetch_history_gql(cursor: Optional[str]) -> Tuple[List[dict], Optional[str]]:
    await ensure_schema()
    last_err = "no history field in GraphQL schema"
    for f in iter_fields(HISTORY_PATTERNS):
        args: Dict[str, Any] = {"limit": 25, "count": 25, "first": 25, "take": 25,
                                "after": cursor, "cursor": cursor, "reverse": True}
        t = _types_arg_fill(f)
        if t:
            args["types"] = t
        q, vars_ = build_query(f, args)
        if not q:
            last_err = "history field requires unknown args: " + f.get("name", "")
            continue
        try:
            data = await gql(q, vars_)
        except Exception as e:
            last_err = str(e)
            continue
        obj = data.get(f["name"])
        rows = extract_rows(obj)
        new_cursor = cursor
        if isinstance(obj, dict):
            for k in ("cursor", "nextCursor", "endCursor"):
                if obj.get(k):
                    new_cursor = obj[k]
                    break
        return [normalize_event(x) for x in rows], new_cursor
    raise RuntimeError(last_err)

async def fetch_history(cursor: Optional[str]) -> Tuple[List[dict], Optional[str]]:
    if GETGEMS_API_KEY:
        try:
            items, cur = await fetch_history_rest(cursor)
            STATE["status"]["source"] = "getgems-rest"
            return items, cur
        except Exception as e:
            log.warning("REST history не удался, пробую GraphQL: %s", e)
    items, cur = await fetch_history_gql(cursor)
    STATE["status"]["source"] = "getgems-graphql"
    return items, cur

async def update_floors(collection: str) -> None:
    """Обновляет флор по моделям одной коллекции (1 страница ~100 лотов)."""
    listings: List[dict] = []
    if GETGEMS_API_KEY:
        try:
            j = await fetch_json(REST_HTTP + f"/nfts/on-sale/{collection}",
                                 params={"limit": 100},
                                 headers={"Authorization": GETGEMS_API_KEY})
            listings = [normalize_event(x) for x in (((j or {}).get("response") or {}).get("items") or [])]
        except Exception as e:
            log.warning("REST on-sale не удался: %s", e)
    if not listings:
        await ensure_schema()
        args: Dict[str, Any] = {"collectionAddress": collection, "address": collection,
                                "collection": collection, "slug": collection,
                                "prettySlug": collection, "limit": 100, "count": 100,
                                "first": 100, "take": 100}
        for f in iter_fields(ONSALE_PATTERNS):
            q, vars_ = build_query(f, args)
            if not q:
                continue
            try:
                data = await gql(q, vars_)
                listings = [normalize_event(x) for x in extract_rows(data.get(f["name"]))]
                if listings:
                    break
            except Exception as e:
                log.warning("on-sale %s: %s", f.get("name", ""), e)
    for it in listings:
        if it["model"] and it["price"] > 0:
            fk = floor_key(collection, it["model"])
            old = STATE["floors"].get(fk)
            STATE["floors"][fk] = it["price"] if old is None else min(old, it["price"])

async def floors_loop() -> None:
    await asyncio.sleep(5)
    while True:
        try:
            while COLLECTION_QUEUE:
                addr = COLLECTION_QUEUE.popleft()
                try:
                    await update_floors(addr)
                except Exception as e:
                    log.warning("floors %s: %s", addr[:12], e)
                await asyncio.sleep(3)
        except Exception as e:
            log.warning("floors_loop: %s", e)
        await asyncio.sleep(5)

# ============================== ОБРАБОТКА СОБЫТИЙ ==============================
def rel_time(ts: float) -> str:
    d = max(0, int(time.time() - ts))
    if d < 60:
        return "только что" if d < 8 else f"{d} сек назад"
    if d < 3600:
        return f"{d // 60} мин назад"
    return f"{d // 3600} ч назад"

def matches(filters: Dict[str, Any], item: Dict[str, Any]) -> bool:
    def has(key: str, val: str) -> bool:
        return (not val) or (val.lower() in str(item.get(key, "") or "").lower())
    if not has("collection", str(filters.get("collection", ""))):
        return False
    if not has("model", str(filters.get("model", ""))):
        return False
    if not has("backdrop", str(filters.get("backdrop", ""))):
        return False
    if filters.get("upgraded_only", True) and not item.get("upgraded"):
        return False
    mp = float(filters.get("max_price") or 0)
    if mp and (not item.get("price") or item["price"] > mp):
        return False
    mpr = float(filters.get("min_profit") or 0)
    if mpr and (item.get("profit") is None or item["profit"] < mpr):
        return False
    return True

async def handle_event(ev: Dict[str, Any]) -> None:
    eid = ev["id"]
    if eid in SEEN_IDS:
        return
    if len(SEEN_IDS) > 6000:
        cutoff = time.time() - 7200
        for k, v in list(SEEN_IDS.items()):
            if v < cutoff:
                del SEEN_IDS[k]
    SEEN_IDS[eid] = time.time()
    STATE["status"]["events"] += 1
    if not (ev["price"] > 0 or ev["upgraded"]):
        return
    if ev["collection"] and ev["collection"] not in COLLECTION_QUEUE:
        COLLECTION_QUEUE.append(ev["collection"])
    floor = floor_for(ev)
    profit: Optional[float] = None
    if floor and ev["price"] > 0:
        profit = round((floor - ev["price"]) / floor * 100, 1)
    item = {**ev, "floor": floor, "profit": profit,
            "link": f"https://getgems.io/nft/{ev['address']}" if ev["address"] else "https://getgems.io/"}
    STATE["items"].appendleft(item)
    now = time.time()
    for uid, f in list(USER_FILTERS.items()):
        if matches(f, item):
            key = (uid, eid)
            if now - ALERTED.get(key, 0) > ALERT_TTL:
                ALERTED[key] = now
                try:
                    ALERT_QUEUE.put_nowait((uid, item))
                except asyncio.QueueFull:
                    pass

async def radar_loop() -> None:
    await asyncio.sleep(2)
    cursor: Optional[str] = None
    while True:
        try:
            events, new_cursor = await fetch_history(cursor)
            if new_cursor and new_cursor != cursor:
                cursor = new_cursor
            for ev in reversed(events):
                await handle_event(ev)
            STATE["status"]["last_ok"] = time.time()
        except Exception as e:
            STATE["status"]["errors"] += 1
            log.warning("radar: %s", e)
            if "no history field" in str(e):
                STATE["status"]["source"] = "unavailable"
                try:
                    await ensure_schema(force=True)
                except Exception:
                    pass
        await asyncio.sleep(POLL_SECONDS)

# ============================== ОТПРАВКА АЛЕРТОВ ==============================
def fmt_filters(f: Dict[str, Any]) -> str:
    lines = []
    for k, label in (("collection", "Коллекция"), ("model", "Модель"), ("backdrop", "Фон")):
        if f.get(k):
            lines.append(f"• {label}: {f[k]}")
    if f.get("max_price"):
        lines.append(f"• Макс цена: {f['max_price']} TON")
    if f.get("min_profit"):
        lines.append(f"• Мин выгода: {f['min_profit']}%")
    lines.append(f"• Только улучшенные: {'да' if f.get('upgraded_only', True) else 'нет'}")
    return "\n".join(lines) if lines else "(фильтры не заданы — присылаю всё)"

async def send_alert(uid: int, item: Dict[str, Any]) -> None:
    if BOT_OBJ is None:
        return
    profit_html = ""
    if item.get("profit") is not None:
        emoji = "🟢" if item["profit"] >= 15 else "⚪"
        profit_html = f"\n{emoji} Выгода: <b>+{item['profit']}%</b> от флора"
    floor_html = f"\n📊 Флор модели: <b>{item['floor']:.2f} TON</b>" if item.get("floor") else ""
    price_html = f"\n💰 Цена: <b>{item['price']:.2f} TON</b>" if item.get("price") else "\n💰 Цена: —"
    tag = "\n🔥 <b>UPGRADED</b>" if item.get("upgraded") else ""
    num = f" • #{item['number']}" if item.get("number") else ""
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🛒 Купить на маркете", url=item["link"]),
        InlineKeyboardButton(text="📡 Открыть радар", web_app=WebAppInfo(url=APP_URL)),
    ]])
    caption = (f"🎁 <b>{item['name']}</b>{tag}\n"
               f"🧩 Модель: {item.get('model') or '—'} • Фон: {item.get('backdrop') or '—'}{num}\n"
               f"🏷 {item.get('collection') or 'gift collection'} • {rel_time(item['ts'])}"
               f"{price_html}{floor_html}{profit_html}")
    try:
        if item.get("image"):
            await BOT_OBJ.send_photo(uid, URLInputFile(item["image"]), caption=caption, reply_markup=kb)
        else:
            await BOT_OBJ.send_message(uid, caption, reply_markup=kb)
    except Exception as e:
        log.warning("alert -> %s: %s", uid, e)

async def alert_loop() -> None:
    while True:
        try:
            uid, item = await ALERT_QUEUE.get()
            await send_alert(uid, item)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("alert_loop: %s", e)
            await asyncio.sleep(2)

# ============================== TELEGRAM-БОТ ==============================
dp = Dispatcher()

@dp.message(CommandStart())
async def cmd_start(m: Message) -> None:
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
        text="📡 Открыть Gift Radar", web_app=WebAppInfo(url=APP_URL))]])
    await m.answer(
        "🎁 <b>Gift Radar</b> — бесплатный радар улучшенных NFT-подарков Telegram и "
        "выгодных лотов на маркетплейсах TON.\n\n"
        "⚙️ Настрой фильтры кнопкой выше (Mini App) или командой:\n"
        "<code>/set model=Redo backdrop=Black max_price=300 min_profit=15</code>\n\n"
        "Команды: /filters — мои фильтры, /stop — выключить алерты, /status — статус радара.",
        reply_markup=kb)

@dp.message(F.web_app_data)
async def on_webapp_data(m: Message) -> None:
    try:
        data = json.loads(m.web_app_data.data or "{}")
        f = {**default_filters(), **(data.get("filters") or {})}
        USER_FILTERS[m.from_user.id] = f
        save_filters()
        await m.answer("✅ Фильтры из Mini App сохранены:\n" + fmt_filters(f))
    except Exception as e:
        log.warning("webapp_data: %s", e)

@dp.message(Command("set"))
async def cmd_set(m: Message) -> None:
    args = (m.text or "").split()[1:]
    f = USER_FILTERS.get(m.from_user.id, default_filters())
    changed = False
    for a in args:
        if "=" not in a:
            continue
        k, v = a.split("=", 1)
        k, v = k.lower().strip(), v.strip()
        if k in ("collection", "model", "backdrop"):
            f[k] = v
        elif k in ("max_price", "min_profit"):
            try:
                f[k] = float(v.replace(",", "."))
            except ValueError:
                continue
        elif k == "upgraded_only":
            f[k] = v.lower() not in ("0", "false", "no", "нет")
        else:
            continue
        changed = True
    if not changed:
        await m.answer("❗ Формат: <code>/set model=Redo backdrop=Black max_price=300 min_profit=15</code>")
        return
    USER_FILTERS[m.from_user.id] = f
    save_filters()
    await m.answer("✅ Фильтры сохранены:\n" + fmt_filters(f))

@dp.message(Command("filters"))
async def cmd_filters(m: Message) -> None:
    f = USER_FILTERS.get(m.from_user.id)
    if not f:
        await m.answer("Фильтры не заданы. Используй /set или Mini App.")
    else:
        await m.answer("🎯 Твои фильтры:\n" + fmt_filters(f))

@dp.message(Command("stop"))
async def cmd_stop(m: Message) -> None:
    USER_FILTERS.pop(m.from_user.id, None)
    save_filters()
    await m.answer("🔕 Алерты выключены. Вернуться: /set или Mini App.")

@dp.message(Command("status"))
async def cmd_status(m: Message) -> None:
    st = STATE["status"]
    await m.answer(
        f"📡 Источник: <b>{st['source']}</b>\n"
        f"✅ Событий обработано: {st['events']}\n"
        f"📊 Флоров моделей в кэше: {len(STATE['floors'])}\n"
        f"⚠️ Ошибок подряд: {st['errors']}\n"
        f"⏱ Аптайм: {rel_time(STATE['started_at'])}")

async def bot_runner() -> None:
    global BOT_OBJ
    while True:
        try:
            BOT_OBJ = Bot(token=BOT_TOKEN, parse_mode=ParseMode.HTML)
            try:
                await BOT_OBJ.set_chat_menu_button(menu_button=MenuButtonWebApp(
                    text="📡 Радар", web_app=WebAppInfo(url=APP_URL)))
            except Exception as e:
                log.warning("menu button: %s (проверь APP_URL — нужен https)", e)
            log.info("Бот запущен (polling)")
            await dp.start_polling(BOT_OBJ, allowed_updates=["message"])
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("bot_runner: %s", e)
            await asyncio.sleep(5)

# ============================== ВЕБ / MINI APP ==============================
def validate_init_data(init_data: str) -> Optional[dict]:
    """Проверка подписи Telegram WebApp initData (HMAC-SHA256, без сторонних библиотек)."""
    if not init_data or not BOT_TOKEN:
        return None
    try:
        pairs = dict(urllib.parse.parse_qsl(init_data, keep_blank_values=True))
        recv = pairs.pop("hash", "")
        if not recv:
            return None
        dcs = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
        secret_key = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        calc = hmac.new(secret_key, dcs.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc, recv):
            return None
        auth_ts = int(pairs.get("auth_date", "0") or 0)
        if auth_ts and time.time() - auth_ts > 86400:
            return None
        user = json.loads(pairs.get("user", "{}"))
        return user if user.get("id") else None
    except Exception:
        return None

INDEX_HTML = ""
try:
    INDEX_HTML = Path(__file__).with_name("index.html").read_text(encoding="utf-8")
except Exception:
    INDEX_HTML = "<h1>index.html not found</h1>"

app = FastAPI(title="Gift Radar", docs_url=None, redoc_url=None)

@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return INDEX_HTML

@app.get("/api/feed")
async def api_feed(limit: int = 100) -> JSONResponse:
    limit = max(1, min(limit, 200))
    items = []
    for it in list(STATE["items"])[:limit]:
        items.append({k: it.get(k) for k in
                      ("id", "name", "model", "backdrop", "number", "ts", "price",
                       "floor", "profit", "image", "link", "collection", "upgraded", "listed")})
    return JSONResponse({"now": time.time(), "items": items, "status": STATE["status"]["source"]})

@app.get("/api/status")
async def api_status() -> JSONResponse:
    st = STATE["status"]
    return JSONResponse({
        "source": st["source"], "events": st["events"], "errors": st["errors"],
        "floors": len(STATE["floors"]), "items": len(STATE["items"]),
        "last_ok": st["last_ok"], "uptime": time.time() - STATE["started_at"],
        "users": len(USER_FILTERS),
    })

@app.post("/api/filters")
async def api_save_filters(request: Request) -> JSONResponse:
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "bad json"}, status_code=400)
    user = validate_init_data(str(body.get("init_data", "")))
    if not user:
        return JSONResponse({"ok": False, "error": "invalid init_data"}, status_code=403)
    f = {**default_filters(), **(body.get("filters") or {})}
    USER_FILTERS[user["id"]] = f
    save_filters()
    log.info("Фильтры сохранены для %s (%s)", user.get("id"), user.get("username", ""))
    return JSONResponse({"ok": True})

# ============================== ЗАПУСК ==============================
async def main() -> None:
    load_filters()
    for c in GIFT_COLLECTIONS:
        if c not in COLLECTION_QUEUE:
            COLLECTION_QUEUE.append(c)
    tasks = [asyncio.create_task(radar_loop()),
             asyncio.create_task(floors_loop()),
             asyncio.create_task(alert_loop())]
    if BOT_TOKEN:
        tasks.append(asyncio.create_task(bot_runner()))
    else:
        log.warning("BOT_TOKEN не задан — работает только веб-радар (ленту можно смотреть в браузере).")
    config = uvicorn.Config(app, host="0.0.0.0", port=PORT,
                            log_level="warning", access_log=False)
    server = uvicorn.Server(config)
    log.info("Gift Radar слушает :%d | APP_URL=%s", PORT, APP_URL)
    try:
        await server.serve()
    finally:
        for t in tasks:
            t.cancel()
        if SESSION and not SESSION.closed:
            await SESSION.close()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
