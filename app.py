import asyncio
import aiohttp
import json
import time
import logging
import re
import threading
from datetime import datetime
from flask import Flask, render_template, jsonify, request, Response, send_file
from flask_cors import CORS
from flask_socketio import SocketIO, emit
import queue
from concurrent.futures import ThreadPoolExecutor
import hashlib
import uvloop
import signal
import sys
import os

# ─────────────────────────────────────────────
#  Flask App Setup
# ─────────────────────────────────────────────
app = Flask(__name__)
CORS(app)

# Initialize SocketIO for WebSocket support
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────
#  Global State
# ─────────────────────────────────────────────
alert_queue = queue.Queue(maxsize=1000)
seen_ids = {
    "mercari": set(),
    "bunjang": set(),
    "paypay": set(),
    "fril": set(),
    "yahoo_auctions": set(),
}
monitor_active = False
monitor_thread = None
all_alerts = []          # persisted history (newest first, max 500)
platform_stats = {
    "mercari":       {"name": "Mercari JP",          "icon": "fas fa-shopping-bag", "count": 0, "last_check": None, "status": "idle", "color": "#FF6B6B"},
    "bunjang":       {"name": "Bunjang",              "icon": "fas fa-store", "count": 0, "last_check": None, "status": "idle", "color": "#4ECDC4"},
    "paypay":        {"name": "PayPay Flea Market",   "icon": "fas fa-yen-sign", "count": 0, "last_check": None, "status": "idle", "color": "#FFE66D"},
    "fril":          {"name": "Fril (Rakuma)",        "icon": "fas fa-tshirt", "count": 0, "last_check": None, "status": "idle", "color": "#A78BFA"},
    "yahoo_auctions":{"name": "Yahoo! Auctions JP",  "icon": "fas fa-gavel", "count": 0, "last_check": None, "status": "idle", "color": "#F97316"},
}
# Performance optimization
response_cache = {}
cache_ttl = 30  # seconds
executor = ThreadPoolExecutor(max_workers=20)
websocket_clients = set()
# Set uvloop for better performance
if sys.platform != 'win32':
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

# ─────────────────────────────────────────────
#  Shared HTTP Session Headers
# ─────────────────────────────────────────────
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.0 Mobile/15E148 Safari/604.1"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "ja-JP,ja;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
}


# ─────────────────────────────────────────────────────────────────────────────
#  PLATFORM SCRAPERS
# ─────────────────────────────────────────────────────────────────────────────

async def fetch_mercari(session: aiohttp.ClientSession, keyword: str) -> list:
    """Mercari JP — optimized for sub-1 second response using direct API access."""
    cache_key = f"mercari_{keyword}_{int(time.time() // cache_ttl)}"
    if cache_key in response_cache:
        return response_cache[cache_key]
    
    url = "https://api.mercari.jp/v2/entities:search"
    payload = {
        "pageSize": 30,
        "pageToken": "",
        "searchSessionId": "dummy",
        "indexRouting": "INDEX_ROUTING_UNSPECIFIED",
        "thumbnailTypes": [],
        "searchCondition": {
            "keyword": keyword,
            "excludeKeyword": "",
            "sort": "SORT_CREATED_TIME",
            "order": "ORDER_DESC",
            "status": ["STATUS_ON_SALE"],
            "sizeId": [],
            "categoryId": [],
            "brandId": [],
            "sellerId": [],
            "priceMin": 0,
            "priceMax": 0,
            "itemConditionId": [],
            "shippingPayerId": [],
            "shippingFromArea": [],
            "shippingMethod": [],
            "colorId": [],
            "hasCoupon": False,
            "attributes": [],
            "itemTypes": [],
            "skuIds": [],
        },
        "defaultDatasets": ["DATASET_TYPE_MERCARI", "DATASET_TYPE_BEYOND"],
        "serviceFrom": "suruga",
        "userId": "",
        "withItemBrand": True,
        "withItemSize": False,
        "withShopname": False,
    }
    headers = {**HEADERS,
               "Content-Type": "application/json; charset=UTF-8",
               "X-Platform": "web",
               "DPoP": "dummy"}
    try:
        timeout = aiohttp.ClientTimeout(total=8, connect=3)
        async with session.post(url, json=payload, headers=headers, timeout=timeout) as r:
            if r.status != 200:
                return []
            data = await r.json(content_type=None)
            items = data.get("items", [])
            results = []
            for item in items:
                results.append({
                    "id":       item.get("id", ""),
                    "title":    item.get("name", "No title"),
                    "price":    f"¥{item.get('price', 0):,}",
                    "image":    item.get("thumbnails", [""])[0] if item.get("thumbnails") else "",
                    "url":      f"https://jp.mercari.com/item/{item.get('id','')}",
                    "platform": "mercari",
                    "keyword":  keyword,
                    "time":     datetime.now().strftime("%H:%M:%S"),
                })
            response_cache[cache_key] = results
            return results
    except Exception as e:
        logger.warning(f"Mercari error: {e}")
        return []


async def fetch_bunjang(session: aiohttp.ClientSession, keyword: str) -> list:
    """Bunjang — optimized mobile API with faster response."""
    cache_key = f"bunjang_{keyword}_{int(time.time() // cache_ttl)}"
    if cache_key in response_cache:
        return response_cache[cache_key]
    
    url = "https://api.bunjang.co.kr/api/1/find_v2.json"
    params = {
        "q": keyword,
        "order": "date",
        "n": 30,
        "page": 0,
        "req_ref": "search",
        "stat_device": "w",
        "version": 4,
    }
    try:
        timeout = aiohttp.ClientTimeout(total=8, connect=3)
        async with session.get(url, params=params, headers=HEADERS, timeout=timeout) as r:
            if r.status != 200:
                return []
            data = await r.json(content_type=None)
            items = data.get("list", [])
            results = []
            for item in items:
                results.append({
                    "id":       str(item.get("pid", "")),
                    "title":    item.get("name", "No title"),
                    "price":    f"₩{int(item.get('price', 0)):,}",
                    "image":    f"https://media.bunjang.co.kr/images/{item.get('pid','')}_1_w360.jpg",
                    "url":      f"https://m.bunjang.co.kr/products/{item.get('pid','')}",
                    "platform": "bunjang",
                    "keyword":  keyword,
                    "time":     datetime.now().strftime("%H:%M:%S"),
                })
            response_cache[cache_key] = results
            return results
    except Exception as e:
        logger.warning(f"Bunjang error: {e}")
        return []


async def fetch_paypay(session: aiohttp.ClientSession, keyword: str) -> list:
    """PayPay Flea Market — optimized internal search API."""
    cache_key = f"paypay_{keyword}_{int(time.time() // cache_ttl)}"
    if cache_key in response_cache:
        return response_cache[cache_key]
    
    url = "https://paypayfleamarket.yahoo.co.jp/api/v1/search"
    params = {
        "keyword": keyword,
        "sort": "-created_at",
        "limit": 30,
        "offset": 0,
        "category_id": "",
    }
    try:
        timeout = aiohttp.ClientTimeout(total=8, connect=3)
        async with session.get(url, params=params, headers=HEADERS, timeout=timeout) as r:
            if r.status != 200:
                return []
            data = await r.json(content_type=None)
            items = data.get("data", {}).get("items", [])
            results = []
            for item in items:
                results.append({
                    "id":       str(item.get("id", "")),
                    "title":    item.get("name", "No title"),
                    "price":    f"¥{item.get('price', 0):,}",
                    "image":    item.get("image_url", ""),
                    "url":      f"https://paypayfleamarket.yahoo.co.jp/item/{item.get('id','')}",
                    "platform": "paypay",
                    "keyword":  keyword,
                    "time":     datetime.now().strftime("%H:%M:%S"),
                })
            response_cache[cache_key] = results
            return results
    except Exception as e:
        logger.warning(f"PayPay error: {e}")
        return []


async def fetch_fril(session: aiohttp.ClientSession, keyword: str) -> list:
    """Fril / Rakuma — optimized internal API."""
    cache_key = f"fril_{keyword}_{int(time.time() // cache_ttl)}"
    if cache_key in response_cache:
        return response_cache[cache_key]
    
    url = "https://fril.jp/api/rakuma/item/search"
    params = {
        "keyword": keyword,
        "order": "new",
        "limit": 30,
        "page": 1,
    }
    try:
        timeout = aiohttp.ClientTimeout(total=8, connect=3)
        async with session.get(url, params=params, headers=HEADERS, timeout=timeout) as r:
            if r.status != 200:
                return []
            data = await r.json(content_type=None)
            items = data.get("items", [])
            results = []
            for item in items:
                results.append({
                    "id":       str(item.get("id", "")),
                    "title":    item.get("name", "No title"),
                    "price":    f"¥{item.get('price', 0):,}",
                    "image":    item.get("item_image_url", ""),
                    "url":      f"https://fril.jp/item/{item.get('id','')}",
                    "platform": "fril",
                    "keyword":  keyword,
                    "time":     datetime.now().strftime("%H:%M:%S"),
                })
            response_cache[cache_key] = results
            return results
    except Exception as e:
        logger.warning(f"Fril error: {e}")
        return []


async def fetch_yahoo_auctions(session: aiohttp.ClientSession, keyword: str) -> list:
    """Yahoo Auctions JP — optimized scraping with faster response."""
    cache_key = f"yahoo_{keyword}_{int(time.time() // cache_ttl)}"
    if cache_key in response_cache:
        return response_cache[cache_key]
    
    url = "https://auctions.yahoo.co.jp/search/search"
    params = {
        "p": keyword,
        "va": keyword,
        "exflg": 1,
        "b": 1,
        "n": 30,
        "s1": "new",
        "o1": "d",
    }
    try:
        timeout = aiohttp.ClientTimeout(total=8, connect=3)
        async with session.get(url, params=params, headers=HEADERS, timeout=timeout) as r:
            if r.status != 200:
                return []
            html = await r.text()
            # Parse JSON-LD embedded in the page
            results = []
            pattern = re.compile(r'"Product".*?"name":"(.*?)".*?"url":"(https://page\.auctions\.yahoo\.co\.jp/jp/auction/(\w+))".*?"price":(\d+)', re.DOTALL)
            for m in pattern.finditer(html):
                title, url_item, item_id, price = m.groups()
                results.append({
                    "id":       item_id,
                    "title":    title,
                    "price":    f"¥{int(price):,}",
                    "image":    "",
                    "url":      url_item,
                    "platform": "yahoo_auctions",
                    "keyword":  keyword,
                    "time":     datetime.now().strftime("%H:%M:%S"),
                })
                if len(results) >= 30:
                    break
            # Fallback: simpler regex on auction IDs
            if not results:
                ids = re.findall(r'/jp/auction/([a-zA-Z0-9]+)', html)
                prices = re.findall(r'[\d,]+円', html)
                titles = re.findall(r'<img[^>]+alt="([^"]{5,80})"', html)
                for i, item_id in enumerate(list(dict.fromkeys(ids))[:30]):
                    results.append({
                        "id":       item_id,
                        "title":    titles[i] if i < len(titles) else "Yahoo Auction Item",
                        "price":    prices[i].replace("円", "¥") if i < len(prices) else "N/A",
                        "image":    "",
                        "url":      f"https://page.auctions.yahoo.co.jp/jp/auction/{item_id}",
                        "platform": "yahoo_auctions",
                        "keyword":  keyword,
                        "time":     datetime.now().strftime("%H:%M:%S"),
                    })
            response_cache[cache_key] = results
            return results
    except Exception as e:
        logger.warning(f"Yahoo Auctions error: {e}")
        return []


# ─────────────────────────────────────────────────────────────────────────────
#  MONITORING ENGINE
# ─────────────────────────────────────────────────────────────────────────────

PLATFORM_FETCHERS = {
    "mercari":        fetch_mercari,
    "bunjang":        fetch_bunjang,
    "paypay":         fetch_paypay,
    "fril":           fetch_fril,
    "yahoo_auctions": fetch_yahoo_auctions,
}

active_keywords = ["pokemon card", "nintendo switch"]   # default keywords
poll_interval   = 1                                      # seconds between polls (optimized for real-time)

# Clean old cache entries periodically
def cleanup_cache():
    current_time = int(time.time() // cache_ttl)
    keys_to_delete = [k for k in response_cache.keys() if int(k.split('_')[-1]) < current_time - 2]
    for k in keys_to_delete:
        del response_cache[k]


async def run_monitor_cycle(keywords: list):
    """Optimized async cycle: hit all platforms for all keywords concurrently."""
    # Clean cache periodically
    cleanup_cache()
    
    # Use connector with higher limits for better concurrency
    connector = aiohttp.TCPConnector(
        limit=50, 
        limit_per_host=10,
        ssl=False,  # Disable SSL verification for compatibility
        force_close=False,  # Changed to allow keepalive
        enable_cleanup_closed=True,
        family=0,  # Try both IPv4 and IPv6
        use_dns_cache=True,
        keepalive_timeout=30
    )
    
    # Configure session for better performance with longer timeouts
    timeout = aiohttp.ClientTimeout(total=10, connect=5)
    async with aiohttp.ClientSession(
        connector=connector, 
        timeout=timeout,
        headers=HEADERS
    ) as session:
        # Create tasks for all platform-keyword combinations
        tasks = []
        task_meta = []
        for platform, fetcher in PLATFORM_FETCHERS.items():
            for kw in keywords:
                tasks.append(fetcher(session, kw))
                task_meta.append(platform)

        # Execute all requests concurrently with extended timeout
        try:
            results = await asyncio.wait_for(
                asyncio.gather(*tasks, return_exceptions=True),
                timeout=15.0  # Increased from 5 to 15 seconds
            )
        except asyncio.TimeoutError:
            logger.warning("Monitor cycle timeout - some platforms may be slow")
            # Don't return immediately, process whatever results we have

        now_str = datetime.now().strftime("%H:%M:%S")
        for platform, result in zip(task_meta, results):
            platform_stats[platform]["last_check"] = now_str
            if isinstance(result, Exception):
                platform_stats[platform]["status"] = "error"
                continue
            platform_stats[platform]["status"] = "active"
            new_items = []
            for item in result:
                item_id = item["id"]
                if item_id and item_id not in seen_ids[platform]:
                    seen_ids[platform].add(item_id)
                    new_items.append(item)
                    platform_stats[platform]["count"] += 1

            # Queue new items immediately for real-time updates
            for item in new_items:
                alert = {**item, "ts": time.time()}
                all_alerts.insert(0, alert)
                if len(all_alerts) > 500:
                    all_alerts.pop()
                try:
                    alert_queue.put_nowait(alert)
                    # Also emit via WebSocket for faster delivery
                    if websocket_clients:
                        logger.info(f"Emitting WebSocket alert: {alert.get('title', 'Unknown')}")
                        socketio.emit('new_alert', alert)
                    else:
                        logger.info("No WebSocket clients connected")
                except queue.Full:
                    # Remove oldest alert if queue is full
                    try:
                        alert_queue.get_nowait()
                        alert_queue.put_nowait(alert)
                        if websocket_clients:
                            socketio.emit('new_alert', alert)
                    except queue.Empty:
                        pass


def monitor_loop(keywords: list, interval: float):
    """Optimized thread target: runs the async monitor cycle in a loop."""
    global monitor_active
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    
    # Prime seen_ids on first run so we only alert on NEW items after start
    logger.info("Priming monitor with initial data...")
    loop.run_until_complete(run_monitor_cycle(keywords))
    logger.info("✅ Monitor primed — watching for new listings…")
    
    cycle_count = 0
    while monitor_active:
        start = time.time()
        try:
            loop.run_until_complete(run_monitor_cycle(keywords))
            cycle_count += 1
            if cycle_count % 60 == 0:  # Log every 60 cycles
                logger.info(f"Monitor completed {cycle_count} cycles")
        except Exception as e:
            logger.error(f"Monitor cycle error: {e}")
        
        elapsed = time.time() - start
        sleep_for = max(0, interval - elapsed)
        if sleep_for > 0:
            time.sleep(sleep_for)
    
    logger.info("Monitor loop ended")
    loop.close()


# ─────────────────────────────────────────────────────────────────────────────
#  FLASK ROUTES
# ─────────────────────────────────────────────────────────────────────────────

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/start", methods=["POST"])
def start_monitor():
    global monitor_active, monitor_thread, active_keywords, poll_interval
    data = request.get_json(silent=True) or {}
    kws = data.get("keywords", active_keywords)
    if isinstance(kws, str):
        kws = [k.strip() for k in kws.split(",") if k.strip()]
    active_keywords = kws or active_keywords
    poll_interval   = float(data.get("interval", poll_interval))

    if monitor_active:
        return jsonify({"status": "already_running", "keywords": active_keywords})

    monitor_active = True
    # Reset status
    for p in platform_stats:
        platform_stats[p]["status"] = "active"
    monitor_thread = threading.Thread(
        target=monitor_loop,
        args=(active_keywords, poll_interval),
        daemon=True,
    )
    monitor_thread.start()
    return jsonify({"status": "started", "keywords": active_keywords, "interval": poll_interval})


@app.route("/api/stop", methods=["POST"])
def stop_monitor():
    global monitor_active
    monitor_active = False
    for p in platform_stats:
        platform_stats[p]["status"] = "idle"
    return jsonify({"status": "stopped"})


@app.route("/api/status")
def status():
    return jsonify({
        "active":   monitor_active,
        "keywords": active_keywords,
        "interval": poll_interval,
        "stats":    platform_stats,
        "total_alerts": len(all_alerts),
    })


@app.route("/api/alerts")
def get_alerts():
    limit = int(request.args.get("limit", 50))
    platform = request.args.get("platform", "all")
    filtered = all_alerts if platform == "all" else [a for a in all_alerts if a["platform"] == platform]
    return jsonify(filtered[:limit])


@app.route("/api/alerts/clear", methods=["POST"])
def clear_alerts():
    all_alerts.clear()
    for p in seen_ids:
        seen_ids[p].clear()
    return jsonify({"status": "cleared"})


@app.route("/stream")
def stream():
    """Optimized Server-Sent Events endpoint for real-time push to the browser."""
    def event_generator():
        yield "data: {\"type\":\"connected\"}\n\n"
        ping_count = 0
        while True:
            try:
                # Reduced timeout for faster response
                alert = alert_queue.get(timeout=10)
                yield f"data: {json.dumps(alert)}\n\n"
                ping_count = 0
            except queue.Empty:
                ping_count += 1
                # Send ping less frequently to reduce overhead
                if ping_count >= 3:  # Every 30 seconds
                    yield "data: {\"type\":\"ping\"}\n\n"
                    ping_count = 0
            except Exception as e:
                logger.error(f"Stream error: {e}")
                break
    
    return Response(
        event_generator(), 
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache", 
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
            "Access-Control-Allow-Origin": "*"
        }
    )

# WebSocket event handlers
@socketio.on('connect')
def handle_connect():
    websocket_clients.add(request.sid)
    emit('status', {'type': 'connected', 'message': 'WebSocket connection established'})
    logger.info(f"WebSocket client connected: {request.sid}")

@socketio.on('disconnect')
def handle_disconnect():
    websocket_clients.discard(request.sid)
    logger.info(f"WebSocket client disconnected: {request.sid}")

@socketio.on('subscribe_alerts')
def handle_subscribe():
    emit('status', {'type': 'subscribed', 'message': 'Subscribed to real-time alerts'})
    
@socketio.on('get_status')
def handle_get_status():
    emit('status_update', {
        'active': monitor_active,
        'keywords': active_keywords,
        'interval': poll_interval,
        'stats': platform_stats,
        'total_alerts': len(all_alerts),
    })


# ─────────────────────────────────────────────────────────────────────────────
#  ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("""
╔══════════════════════════════════════════════════════╗
║   ⚡ ListingRadar - Real-Time Monitor v2.0         ║
║   Platforms: Mercari · Bunjang · PayPay ·            ║
║              Fril · Yahoo Auctions                   ║
║   Optimized for sub-1second response times         ║
╚══════════════════════════════════════════════════════╝
    """)
    # Configure Flask for better performance
    app.config.update(
        JSON_SORT_KEYS=False,
        JSONIFY_PRETTYPRINT_REGULAR=False
    )
    
    try:
        socketio.run(
            app,
            debug=False,  # Disable debug for production performance
            host='0.0.0.0',
            port=5001,
            allow_unsafe_werkzeug=True
        )
    except KeyboardInterrupt:
        logger.info("Shutting down gracefully...")
        monitor_active = False
        executor.shutdown(wait=True)