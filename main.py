import os
import re
import csv
import io
import json
import time
import random
import sqlite3
import asyncio
from collections import deque
import httpx
from fastapi import FastAPI, Request, Query, HTTPException

app = FastAPI()

VERIFY_TOKEN = os.getenv("VERIFY_TOKEN", "my_secret_verify_123")
PAGE_ACCESS_TOKEN = os.getenv("PAGE_ACCESS_TOKEN", "")
IG_ACCOUNT_ID = os.getenv("IG_ACCOUNT_ID", "17841409708145469")
GRAPH_URL = "https://graph.facebook.com/v21.0"
MAX_DMS_PER_HOUR = int(os.getenv("MAX_DMS_PER_HOUR", "150"))

SHEET_CSV_URL = os.getenv(
    "SHEET_CSV_URL",
    "https://docs.google.com/spreadsheets/d/e/2PACX-1vRM2r2NjiZEiC9bmh9qTlvfYlA98IEIm5fDkW-1W53ToF0o514p5XpbJ07hgmHVfCo7U4ZyozqqVO1G/pub?gid=0&single=true&output=csv",
)
SHEET_SYNC_INTERVAL = 300  # seconds (5 minutes)
LAST_SHEET_SYNC = 0.0

with open("config.json", "r", encoding="utf-8-sig") as f:
    CONFIG = json.load(f)

# Persistent SQLite DB to avoid duplicate link DMs even after server restarts
conn = sqlite3.connect("sent_logs.db", check_same_thread=False)
conn.execute(
    "CREATE TABLE IF NOT EXISTS sent (media_id TEXT, user_id TEXT, ts REAL, PRIMARY KEY(media_id, user_id))"
)
conn.execute(
    "CREATE TABLE IF NOT EXISTS handled_comments (comment_id TEXT PRIMARY KEY, ts REAL)"
)
conn.commit()

dm_queue = asyncio.Queue()
recent_sends = deque()  # timestamps of DMs sent in last 3600s
shortcode_cache = {}  # {media_id: shortcode} taaki API baar-baar call na ho


def already_sent(media_id: str, user_id: str) -> bool:
    cur = conn.execute(
        "SELECT 1 FROM sent WHERE media_id=? AND user_id=?", (media_id, user_id)
    )
    return cur.fetchone() is not None


def mark_sent(media_id: str, user_id: str):
    conn.execute(
        "INSERT OR IGNORE INTO sent (media_id, user_id, ts) VALUES (?, ?, ?)",
        (media_id, user_id, time.time()),
    )
    conn.commit()


def comment_already_handled(comment_id: str) -> bool:
    cur = conn.execute(
        "SELECT 1 FROM handled_comments WHERE comment_id=?", (comment_id,)
    )
    return cur.fetchone() is not None


def mark_comment_handled(comment_id: str):
    conn.execute(
        "INSERT OR IGNORE INTO handled_comments (comment_id, ts) VALUES (?, ?)",
        (comment_id, time.time()),
    )
    conn.commit()


def keyword_matched(text: str, keywords: list) -> bool:
    for kw in keywords:
        if re.search(rf"\b{re.escape(kw.lower().strip())}\b", text):
            return True
    return False


def reload_config():
    global CONFIG
    with open("config.json", "r", encoding="utf-8-sig") as f:
        CONFIG = json.load(f)


async def sync_reels_from_sheet(client: httpx.AsyncClient, force: bool = False):
    """Fetch latest reels from published Google Sheet CSV every 5 mins (falls back to config.json)."""
    global CONFIG, LAST_SHEET_SYNC
    if not SHEET_CSV_URL:
        return
    if not force and (time.time() - LAST_SHEET_SYNC < SHEET_SYNC_INTERVAL):
        return
    try:
        resp = await client.get(SHEET_CSV_URL, follow_redirects=True)
        if resp.status_code == 200:
            reader = csv.DictReader(io.StringIO(resp.text))
            new_reels = {}
            for row in reader:
                sc = (row.get("shortcode") or "").strip()
                if not sc:
                    continue
                kws = [
                    k.strip().lower()
                    for k in (row.get("keywords") or "").split(",")
                    if k.strip()
                ]
                new_reels[sc] = {
                    "keywords": kws,
                    "link": (row.get("link") or "").strip(),
                    "dm_text": (row.get("dm_text") or "").strip(),
                    "button_title": (row.get("button_title") or "Open Link").strip(),
                    "skip_follow_gate": (row.get("skip_follow_gate") or "").strip().lower() == "true",
                }
            if new_reels:
                CONFIG["reels"] = new_reels
                LAST_SHEET_SYNC = time.time()
                print(f"Synced {len(new_reels)} reels from Google Sheet.")
        else:
            print("Sheet sync HTTP error:", resp.status_code)
    except Exception as e:
        print("Sheet sync error:", e)


async def get_shortcode(client: httpx.AsyncClient, media_id: str) -> str:
    """Fetch Instagram Reel shortcode from numeric media_id (cached in memory)."""
    if media_id in shortcode_cache:
        return shortcode_cache[media_id]
    try:
        resp = await client.get(
            f"{GRAPH_URL}/{media_id}",
            params={
                "fields": "shortcode",
                "access_token": PAGE_ACCESS_TOKEN,
            },
        )
        if resp.status_code == 200:
            sc = resp.json().get("shortcode", "")
            if sc:
                shortcode_cache[media_id] = sc
                return sc
        else:
            print("Shortcode lookup API error:", resp.status_code, resp.text)
    except Exception as e:
        print("Shortcode lookup error:", e)
    return ""


async def is_user_following(client: httpx.AsyncClient, user_id: str) -> bool:
    """Check if the Instagram user follows this business/creator account."""
    try:
        resp = await client.get(
            f"{GRAPH_URL}/{user_id}",
            params={
                "fields": "name,username,is_user_follow_business",
                "access_token": PAGE_ACCESS_TOKEN,
            },
        )
        if resp.status_code == 200:
            data = resp.json()
            return bool(data.get("is_user_follow_business", False))
        print("Follow check API error:", resp.status_code, resp.text)
    except Exception as e:
        print("Follow check exception:", e)
    return False


def build_follow_gate_message(media_id: str, is_retry: bool = False) -> dict:
    fg = CONFIG.get("follow_gate", {})
    ig_user = CONFIG.get("ig_username", "zyphralab")
    text = fg.get("not_following_text") if is_retry else fg.get("text")
    return {
        "attachment": {
            "type": "template",
            "payload": {
                "template_type": "button",
                "text": text,
                "buttons": [
                    {
                        "type": "web_url",
                        "url": f"https://www.instagram.com/{ig_user}/",
                        "title": fg.get("follow_button_title", "Follow Profile"),
                    },
                    {
                        "type": "postback",
                        "title": fg.get("check_button_title", "i'm following"),
                        "payload": f"CHECK_FOLLOW|{media_id}",
                    },
                ],
            },
        }
    }


def build_link_message(rule: dict) -> dict:
    btn_title = rule.get("button_title", "Open Link")
    return {
        "attachment": {
            "type": "template",
            "payload": {
                "template_type": "button",
                "text": rule["dm_text"],
                "buttons": [
                    {
                        "type": "web_url",
                        "url": rule["link"],
                        "title": btn_title,
                    }
                ],
            },
        }
    }


@app.get("/")
async def home():
    return {
        "status": "Safe Instagram Auto-DM bot running",
        "queued": dm_queue.qsize(),
        "reels_loaded": len(CONFIG.get("reels", {})),
    }


@app.get("/webhook")
async def verify_webhook(
    hub_mode: str = Query(None, alias="hub.mode"),
    hub_verify_token: str = Query(None, alias="hub.verify_token"),
    hub_challenge: str = Query(None, alias="hub.challenge"),
):
    if hub_mode == "subscribe" and hub_verify_token == VERIFY_TOKEN:
        return int(hub_challenge)
    raise HTTPException(status_code=403, detail="Verification failed")


@app.post("/webhook")
async def receive_webhook(request: Request):
    body = await request.json()
    for entry in body.get("entry", []):
        # 1. Reel comment events
        for change in entry.get("changes", []):
            if change.get("field") == "comments":
                val = change.get("value", {})
                comment_id = val.get("id")
                text = (val.get("text") or "").lower().strip()
                user_id = val.get("from", {}).get("id")
                media_id = val.get("media", {}).get("id")

                if comment_id and user_id and media_id and text:
                    if comment_already_handled(comment_id):
                        continue
                    mark_comment_handled(comment_id)
                    await dm_queue.put({
                        "type": "comment",
                        "comment_id": comment_id,
                        "text": text,
                        "user_id": user_id,
                        "media_id": media_id,
                    })

        # 2. Button click (postback) events — e.g. "i'm following"
        for msg_event in entry.get("messaging", []):
            postback = msg_event.get("postback")
            sender_id = msg_event.get("sender", {}).get("id")
            if postback and sender_id:
                payload = postback.get("payload", "")
                if payload.startswith("CHECK_FOLLOW|"):
                    media_id = payload.split("|", 1)[1]
                    await dm_queue.put({
                        "type": "postback",
                        "user_id": sender_id,
                        "media_id": media_id,
                    })

    return {"status": "ok"}


async def wait_for_hourly_cap():
    while True:
        now = time.time()
        while recent_sends and now - recent_sends[0] > 3600:
            recent_sends.popleft()
        if len(recent_sends) < MAX_DMS_PER_HOUR:
            return
        sleep_time = max(10, 3600 - (now - recent_sends[0]) + 5)
        print(f"Rate guard active: waiting {int(sleep_time)}s")
        await asyncio.sleep(min(sleep_time, 60))


async def handle_event(item: dict):
    media_id = item["media_id"]
    user_id = item["user_id"]

    if already_sent(media_id, user_id):
        return

    async with httpx.AsyncClient(timeout=15) as client:
        # Pehle Google Sheet CSV se sync karo (har 5 min me refresh, fail hone par config.json fallback)
        await sync_reels_from_sheet(client)

        # Pehle numeric media_id check karo, phir shortcode (e.g. DhQFydsBYDy)
        rule = CONFIG["reels"].get(media_id)
        if not rule:
            sc = await get_shortcode(client, media_id)
            rule = CONFIG["reels"].get(sc, CONFIG["default"])

        if item["type"] == "comment":
            if not keyword_matched(item["text"], rule["keywords"]):
                return

        await wait_for_hourly_cap()

        if item["type"] == "comment":
            if rule.get("skip_follow_gate", False):
                # Direct link without follow gate
                recipient = {"comment_id": item["comment_id"]}
                following = True
                message_payload = build_link_message(rule)
            else:
                # 2-button Follow-Gate DM
                recipient = {"comment_id": item["comment_id"]}
                following = False
                message_payload = build_follow_gate_message(media_id, is_retry=False)
        else:
            # Postback ("i'm following" click) ke baad user consent milta hai -> tab follow check karo
            following = await is_user_following(client, user_id)
            recipient = {"id": user_id}
            if following:
                message_payload = build_link_message(rule)
            else:
                message_payload = build_follow_gate_message(media_id, is_retry=True)

        dm_resp = await client.post(
            f"{GRAPH_URL}/{IG_ACCOUNT_ID}/messages",
            params={"access_token": PAGE_ACCESS_TOKEN},
            json={
                "recipient": recipient,
                "message": message_payload,
            },
        )

        if dm_resp.status_code == 429 or dm_resp.status_code >= 500:
            print("Meta rate/server limit hit, pausing 5 mins:", dm_resp.text)
            await dm_queue.put(item)
            await asyncio.sleep(300)
            return

        if dm_resp.status_code != 200:
            print("DM error:", dm_resp.status_code, dm_resp.text)
            return

        recent_sends.append(time.time())

        # Mark as permanently sent ONLY when the actual link was delivered
        if following:
            mark_sent(media_id, user_id)

        # Public reply only for comment events
        if item["type"] == "comment":
            reply_text = random.choice(CONFIG["public_replies"])
            await asyncio.sleep(random.uniform(1.0, 2.5))
            await client.post(
                f"{GRAPH_URL}/{item['comment_id']}/replies",
                params={"access_token": PAGE_ACCESS_TOKEN},
                json={"message": reply_text},
            )


async def worker():
    # Startup par ek baar sheet sync try karo
    async with httpx.AsyncClient(timeout=15) as client:
        await sync_reels_from_sheet(client, force=True)

    while True:
        item = await dm_queue.get()
        try:
            await handle_event(item)
        except Exception as e:
            print("Worker error:", e)
        finally:
            dm_queue.task_done()
            await asyncio.sleep(random.uniform(3.0, 7.0))


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(worker())
