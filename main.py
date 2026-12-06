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
    return f / 1e9 if abs(f) >= 1e6 else f

def parse_ts(v: Any) -> float:
    if v is None:
        return time.time()
    if isinstance(v, (int, float)):
        return float(v) if v > 1e9 else time.time()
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
    link = f"https://getgems.io{address}" if address else "https://getgems.io"
    return {"id": address or f"{name}-{ts:.0f}", "name": name, "model": model,
            "backdrop": backdrop, "number": m.group(1) if m else "", "type": ev_type,
            "ts": ts, "price": price, "address": address, "collection": collection,
            "image": image, "upgraded": upgraded, "listed": bool(sale), "link": link}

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

def enrich(it: Dict[str, Any]) -> Dict[str, Any]:
    fl = floor_for(it)
    profit = None
    if fl and fl > 0 and it["price"] > 0:
        profit = round((fl - it["price"]) / fl * 100, 1)
    return {**it, "floor": fl, "profit": profit}

HISTORY_PATTERNS = [r"history.*gift", r"gift.*history", r"nfts?.*history",
                    r"history", r"events?", r"activity", r"feed"]
ONSALE_PATTERNS = [r"on.?sale", r"sale", r"listed", r"market"]

def _types_arg_fill(field: dict) -> Optional[List[str]]:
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
            log.warning("REST history failed: %s", e)
    items, cur = await fetch_history_gql(cursor)
    STATE["status"]["source"] = "getgems-graphql"
    return items, cur

async def update_floors(collection: str) -> None:
    listings: List[dict] = []
    if GETGEMS_API_KEY:
        try:
            j = await fetch_json(REST_HTTP + f"/nfts/on-sale/{collection}",
                                 params={"limit": 100},
                                 headers={"Authorization": GETGEMS_API_KEY})
            listings = [normalize_event(x) for x in (((j or {}).get("response") or {}).get("items") or [])]
        except Exception:
            pass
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
            except Exception:
                pass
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
                except Exception:
                    pass
                await asyncio.sleep(2)
        except Exception:
            pass
        await asyncio.sleep(5)

def match_user(flt: Dict[str, Any], it: Dict[str, Any]) -> bool:
    def has(v: str, txt: str) -> bool:
        return not v or v.lower() in (txt or "").lower()
    if not has(flt.get("collection", ""), it.get("collection", "")):
        return False
    if not has(flt.get("model", ""), it.get("model", "")):
        return False
    if not has(flt.get("backdrop", ""), it.get("backdrop", "")):
        return False
    if flt.get("upgraded_only", True) and not it.get("upgraded"):
        return False
  
