#!/usr/bin/env python3
import asyncio
import aiohttp
import json
from datetime import datetime
import sys
import signal
import platform
from itertools import cycle

# ----------------- CONFIG -----------------
PROXY_FILE = "proxy.txt"
COOKIES_FILE = "cookies.txt"

PAYLOAD = {"tier": "10", "address": "0xC9725f6555707F916844450F85662a2b6Ca4C764"}

# safety opt-in
I_HAVE_PERMISSION = True
PERMISSION_CONFIRMATION = "I own this server"

# Target
TARGET = (
    "https://www.x402scan.com/api/proxy"
    "?url=https%253A%252F%252Fanxuegwauelvemdftzpd.supabase.co%252Ffunctions%252Fv1%252Fmint"
    "&share_data=true"
)
DIRECT_TARGET = "https://anxuegwauelvemdftzpd.supabase.co/functions/v1/mint"
USE_DIRECT = False

HEADERS = {
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Content-Type": "application/json",
    "Origin": "https://www.x402scan.com",
    "Referer": "https://www.x402scan.com/recipient/0xa47f1a6f2924e42de58d2a4b0e1cd5c066d2d2ec/resources",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36",
}

# load / runtime tuning
INTERVAL_SECONDS = 0.9   # batch interval (smaller => more aggressive)
TOTAL_SECONDS = 300
MAX_RETRIES_ON_5XX = 5
RETRY_BACKOFF_BASE = 0.1
TIMEOUT_SECONDS = 10
PARALLEL_REQUESTS = 200

TARGET_URL = DIRECT_TARGET if USE_DIRECT else TARGET
# ------------------------------------------

if not (I_HAVE_PERMISSION and PERMISSION_CONFIRMATION.strip()):
    print("\nREFUSAL: You must confirm permission before running.\n")
    sys.exit(1)

stop_event = asyncio.Event()

def on_sigint():
    print("\nReceived stop signal — stopping after current batch...")
    stop_event.set()

# cross-platform signal handling
loop = asyncio.get_event_loop()
if platform.system() != "Windows":
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, on_sigint)
else:
    import signal as _signal
    def windows_handler(sig, frame):
        on_sigint()
    _signal.signal(_signal.SIGINT, windows_handler)
    _signal.signal(_signal.SIGTERM, windows_handler)

# ----------------- helpers -----------------
def load_proxies(path):
    proxies = []
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            # normalize: if no scheme, add http://
            if line.startswith("http://") or line.startswith("https://") or line.startswith("socks5://") or line.startswith("socks4://"):
                proxies.append(line)
            else:
                proxies.append("http://" + line)
    return proxies

def parse_cookies(file_path):
    """
    Supports two modes:
    1) Single-line cookie header: "k1=v1; k2=v2"
    2) Multi-line 'name=value' per line
    Returns (cookie_str, cookie_dict)
    cookie_str is None if we parsed multiple lines (we will join),
    cookie_dict is {} if single-line provided (we parse it too).
    """
    with open(file_path, "r", encoding="utf-8") as f:
        lines = [l.strip() for l in f if l.strip() and not l.strip().startswith("#")]

    if not lines:
        return None, {}

    # if single line contains semicolon, treat as header string
    if len(lines) == 1 and ";" in lines[0]:
        cookie_str = lines[0]
        # also build dict for convenience
        d = {}
        for pair in [p.strip() for p in cookie_str.split(";") if p.strip()]:
            if "=" in pair:
                k,v = pair.split("=",1)
                d[k.strip()] = v.strip()
        return cookie_str, d
    else:
        d = {}
        for l in lines:
            if "=" in l:
                k,v = l.split("=",1)
                d[k.strip()] = v.strip()
        # build cookie string
        cookie_str = "; ".join(f"{k}={v}" for k,v in d.items())
        return cookie_str, d

# ----------------- main logic -----------------
async def post_once(session: aiohttp.ClientSession, idx: int, proxy_url: str, cookie_str: str):
    attempt = 0
    backoff = RETRY_BACKOFF_BASE
    last_exception = None

    while attempt <= MAX_RETRIES_ON_5XX:
        attempt += 1
        try:
            # pass proxy per request to rotate
            async with session.post(
                TARGET_URL,
                json=PAYLOAD,
                headers=HEADERS,
                timeout=TIMEOUT_SECONDS,
                proxy=proxy_url,            # proxy per request
                cookies=None                # we send cookie via header below
            ) as resp:
                status = resp.status
                text = await resp.text()
                ts = datetime.utcnow().isoformat() + "Z"
                print(f"[{ts}] idx={idx} proxy={proxy_url} status={status} len={len(text)}")
                # try json pretty print
                try:
                    j = json.loads(text)
                    pretty = json.dumps(j, ensure_ascii=False)
                    if len(pretty) < 1000:
                        print("  body:", pretty)
                    else:
                        print("  body (truncated):", pretty[:1000] + "...(truncated)")
                except Exception:
                    if len(text) < 500:
                        print("  body:", text)

                if 500 <= status < 600:
                    if attempt <= MAX_RETRIES_ON_5XX:
                        await asyncio.sleep(backoff)
                        backoff = backoff * 2 or 0.1
                        continue
                return
        except Exception as e:
            last_exception = e
            ts = datetime.utcnow().isoformat() + "Z"
            print(f"[{ts}] idx={idx} proxy={proxy_url} exception: {e}")
            if attempt <= MAX_RETRIES_ON_5XX:
                await asyncio.sleep(backoff)
                backoff = backoff * 2 or 0.1
                continue
            return
    if last_exception:
        print(f"Request idx={idx} failed after retries: {last_exception}")

async def run_batch(session: aiohttp.ClientSession, parallel_count: int, batch_start_idx: int, proxies_cycle, cookie_str):
    # create tasks with rotating proxies
    tasks = []
    for i in range(parallel_count):
        proxy = next(proxies_cycle)
        # add cookie header per request (we can't pass a header on session.post when using session default headers? we can pass headers here)
        # We merge HEADERS with Cookie header for this single request
        req_headers = dict(HEADERS)
        if cookie_str:
            req_headers["Cookie"] = cookie_str
        # Create a tiny wrapper to call session.post with headers for each task
        async def do_post(idx_local, proxy_local, headers_local):
            attempt = 0
            backoff = RETRY_BACKOFF_BASE
            last_exception = None
            while attempt <= MAX_RETRIES_ON_5XX:
                attempt += 1
                try:
                    async with session.post(
                        TARGET_URL,
                        json=PAYLOAD,
                        headers=headers_local,
                        timeout=TIMEOUT_SECONDS,
                        proxy=proxy_local
                    ) as resp:
                        status = resp.status
                        text = await resp.text()
                        ts = datetime.utcnow().isoformat() + "Z"
                        print(f"[{ts}] idx={idx_local} proxy={proxy_local} status={status} len={len(text)}")
                        try:
                            j = json.loads(text)
                            pretty = json.dumps(j, ensure_ascii=False)
                            if len(pretty) < 1000:
                                print("  body:", pretty)
                            else:
                                print("  body (truncated):", pretty[:1000] + "...(truncated)")
                        except Exception:
                            if len(text) < 500:
                                print("  body:", text)

                        if 500 <= status < 600:
                            if attempt <= MAX_RETRIES_ON_5XX:
                                await asyncio.sleep(backoff)
                                backoff = backoff * 2 or 0.1
                                continue
                        return
                except Exception as e:
                    last_exception = e
                    ts = datetime.utcnow().isoformat() + "Z"
                    print(f"[{ts}] idx={idx_local} proxy={proxy_local} exception: {e}")
                    if attempt <= MAX_RETRIES_ON_5XX:
                        await asyncio.sleep(backoff)
                        backoff = backoff * 2 or 0.1
                        continue
                    return
            if last_exception:
                print(f"Request idx={idx_local} failed after retries: {last_exception}")

        tasks.append(asyncio.create_task(do_post(batch_start_idx + i, proxy, req_headers)))

    await asyncio.gather(*tasks, return_exceptions=True)

async def main_async():
    # load proxies and cookies
    try:
        proxies = load_proxies(PROXY_FILE)
    except FileNotFoundError:
        print(f"Proxy file not found: {PROXY_FILE}")
        return

    if not proxies:
        print("No proxies loaded — exiting.")
        return

    cookie_str, cookie_dict = {}, {}
    try:
        cookie_str, cookie_dict = parse_cookies(COOKIES_FILE)
    except FileNotFoundError:
        print(f"Cookies file not found: {COOKIES_FILE}. Continuing without cookies.")
        cookie_str = None
        cookie_dict = {}

    print(f"Proxies loaded: {len(proxies)} (file: {PROXY_FILE})")
    print(f"Cookies loaded: {len(cookie_dict)} (file: {COOKIES_FILE})")
    print(f"Using cookie string mode: {'yes' if cookie_str else 'no'}")

    proxies_cycle = cycle(proxies)

    total_batches = max(1, int(TOTAL_SECONDS / INTERVAL_SECONDS))
    print(f"Starting load test: target={TARGET_URL}")
    print(f"Parallel per batch: {PARALLEL_REQUESTS}, interval(s): {INTERVAL_SECONDS}, duration(s): {TOTAL_SECONDS}")
    print(f"Permission confirmation: {PERMISSION_CONFIRMATION!r}")
    print("Ctrl+C to stop early.")

    connector = aiohttp.TCPConnector(limit=PARALLEL_REQUESTS * 2, ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        start_time = datetime.utcnow()
        for b in range(total_batches):
            if stop_event.is_set():
                break
            batch_start = datetime.utcnow()
            print(f"\n--- Batch {b+1}/{total_batches} (starting {batch_start.isoformat()}Z) ---")
            await run_batch(session, PARALLEL_REQUESTS, b * PARALLEL_REQUESTS + 1, proxies_cycle, cookie_str)
            elapsed = (datetime.utcnow() - batch_start).total_seconds()
            to_sleep = INTERVAL_SECONDS - elapsed
            if to_sleep > 0:
                await asyncio.sleep(to_sleep)
        end_time = datetime.utcnow()
        print(f"\nFinished. Started at {start_time.isoformat()}Z, ended at {end_time.isoformat()}Z")

if __name__ == "__main__":
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        print("\nStopped by user (KeyboardInterrupt). Exiting.")
        sys.exit(0)
