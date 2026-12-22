import os
import re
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
GRAPH_URL = "https://graph.facebook.com/v21.0"
MAX_DMS_PER_HOUR = int(os.getenv("MAX_DMS_PER_HOUR", "150"))

with open("config.json", "r", encoding="utf-8-sig") as f:
    CONFIG = json.load(f)

# Persistent SQLite DB to avoid duplicate DMs even after server restarts
conn = sqlite3.connect("sent_logs.db", check_same_thread=False)
conn.execute(
    "CREATE TABLE IF NOT EXISTS sent (media_id TEXT, user_id TEXT, ts REAL, PRIMARY KEY(media_id, user_id))"
)
conn.commit()

dm_queue = asyncio.Queue()
recent_sends = deque()  # timestamps of DMs sent in last 3600s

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

def keyword_matched(text: str, keywords: list) -> bool:
    for kw in keywords:
        if re.search(rf"\b{re.escape(kw.lower().strip())}\b", text):
            return True
    return False

def reload_config():
    global CONFIG
    with open("config.json", "r", encoding="utf-8-sig") as f:
        CONFIG = json.load(f)

@app.get("/")
async def home():
    return {"status": "Safe Instagram Auto-DM bot running", "queued": dm_queue.qsize()}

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
        for change in entry.get("changes", []):
            if change.get("field") == "comments":
                val = change.get("value", {})
                comment_id = val.get("id")
                text = (val.get("text") or "").lower().strip()
                user_id = val.get("from", {}).get("id")
                media_id = val.get("media", {}).get("id")

                # Ignore empty comments or missing IDs
                if comment_id and user_id and media_id and text:
                    await dm_queue.put({
                        "comment_id": comment_id,
                        "text": text,
                        "user_id": user_id,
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

async def send_dm_and_reply(item):
    if already_sent(item["media_id"], item["user_id"]):
        return

    reload_config()
    rule = CONFIG["reels"].get(item["media_id"], CONFIG["default"])
    if not keyword_matched(item["text"], rule["keywords"]):
        return

    await wait_for_hourly_cap()

    msg_text = f"{rule['dm_text']}\n{rule['link']}"
    reply_text = random.choice(CONFIG["public_replies"])

    async with httpx.AsyncClient(timeout=15) as client:
        # 1. Send Private Reply (DM tied to comment)
        dm_resp = await client.post(
            f"{GRAPH_URL}/me/messages",
            params={"access_token": PAGE_ACCESS_TOKEN},
            json={
                "recipient": {"comment_id": item["comment_id"]},
                "message": {"text": msg_text},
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

        # Mark sent only after successful DM
        mark_sent(item["media_id"], item["user_id"])
        recent_sends.append(time.time())

        # 2. Small gap before public reply
        await asyncio.sleep(random.uniform(1.0, 2.5))
        await client.post(
            f"{GRAPH_URL}/{item['comment_id']}/replies",
            params={"access_token": PAGE_ACCESS_TOKEN},
            json={"message": reply_text},
        )

async def worker():
    while True:
        item = await dm_queue.get()
        try:
            await send_dm_and_reply(item)
        except Exception as e:
            print("Worker error:", e)
        finally:
            dm_queue.task_done()
            # Natural random jitter delay
            await asyncio.sleep(random.uniform(3.0, 7.0))

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(worker())
