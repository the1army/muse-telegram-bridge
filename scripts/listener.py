#!/usr/bin/env python3
"""Awake-mode Telegram listener: direct getUpdates long polling.

While Muse is awake this replaces the Cloudflare queue: the webhook is OFF
(POST /webhook-off on the bridge) and this script reads Telegram directly,
appending allowlisted messages to a local JSONL queue that Muse's periodic
check (every few seconds) picks up. When Muse sleeps, heartbeats stop and
the bridge Worker's cron watchdog re-arms the webhook, so the next message
queues on Cloudflare and the wake email fires. Never run this while the
webhook is armed: Telegram allows only one of webhook / getUpdates, and
this script exits on that conflict so the CF queue fallback can take over.

Environment:
  BOT_TOKEN       bot token (from a secret store, never hardcode)
  ALLOWED_USER_ID numeric Telegram user id (only this user is queued)
  QUEUE_PATH      default ./telegram-queue.jsonl
  STATE_PATH      default ./telegram-listener-state.json (getUpdates offset)
  INBOX_DIR       default ./telegram-inbox (downloaded attachments <20MB)
  TYPING_PATH     default ./telegram-typing.json (shared with
                  send-telegram.py: while this file exists and has not
                  expired, typing is refreshed every 4s; sending the
                  reply deletes it, so typing stops when the reply lands)
  STATUS_PATH     default ./telegram-status.json (shared with
                  send-telegram.py: live-status message id inside the
                  chat, edited at milestones, deleted when reply lands)
  BRIDGE_URL      bridge Worker base URL (for the awake heartbeat)
  QUEUE_SECRET    bridge queue secret (heartbeat auth; secret store only)
"""
import fcntl
import glob
import hashlib
import json
import os
import sys
import threading
import time
import urllib.parse
import urllib.request

TOKEN = os.environ.get("BOT_TOKEN", "")
ALLOWED = int(os.environ.get("ALLOWED_USER_ID", "0") or 0)
QUEUE_PATH = os.environ.get("QUEUE_PATH", "./telegram-queue.jsonl")
STATE_PATH = os.environ.get("STATE_PATH", "./telegram-listener-state.json")
INBOX = os.environ.get("INBOX_DIR", "./telegram-inbox")
MAX_FILE = 20 * 1024 * 1024
TYPING_PATH = os.environ.get("TYPING_PATH", "./telegram-typing.json")
STATUS_PATH = os.environ.get("STATUS_PATH", "./telegram-status.json")
# Exactly-once queue claiming (optional): HOOK_STATE_DIR is the wake-hook's
# state dir holding last_local_sig + last_local_wake_ts; REPLIED_PATH is
# send-telegram.py's replied log. Unset HOOK_STATE_DIR disables claiming.
HOOK_STATE_DIR = os.environ.get("HOOK_STATE_DIR", "")
REPLIED_PATH = os.environ.get("REPLIED_PATH", "./telegram-replied.jsonl")
if not TOKEN or not ALLOWED:
    sys.exit("BOT_TOKEN and ALLOWED_USER_ID env vars are required")


def api(method, params=None, timeout=70):
    data = urllib.parse.urlencode(params or {}).encode()
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{TOKEN}/{method}", data=data)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def load_offset():
    try:
        return int(json.load(open(STATE_PATH)).get("offset", 0))
    except Exception:
        return 0


def save_offset(offset):
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"offset": offset}, f)
    os.replace(tmp, STATE_PATH)


def enqueue(item):
    with open(QUEUE_PATH, "a") as f:
        f.write(json.dumps(item, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def download_file(file_id, name_hint):
    info = api("getFile", {"file_id": file_id}, timeout=30)
    if not info.get("ok"):
        return None, "getFile failed"
    fp = info["result"]["file_path"]
    if (info["result"].get("file_size") or 0) > MAX_FILE:
        return None, "file over 20MB"
    os.makedirs(INBOX, exist_ok=True)
    safe = os.path.basename(name_hint or os.path.basename(fp)) or "file"
    dest = os.path.join(INBOX, f"{int(time.time())}-{safe}")
    url = f"https://api.telegram.org/file/bot{TOKEN}/{fp}"
    total = 0
    with urllib.request.urlopen(url, timeout=120) as resp, open(dest, "wb") as out:
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_FILE:
                out.close(); os.unlink(dest)
                return None, "file over 20MB"
            out.write(chunk)
    return dest, None



def arm_typing(chat_id, message_id, seconds=180):
    """Typing stays on until the reply is sent (send-telegram.py deletes
    TYPING_PATH) or the expiry passes. Only ever armed for an allowlisted
    message, never when idle."""
    try:
        parent = os.path.dirname(os.path.abspath(TYPING_PATH))
        os.makedirs(parent, exist_ok=True)
        tmp = TYPING_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"chat_id": chat_id, "message_id": message_id,
                       "expires": int(time.time()) + seconds}, f)
        os.replace(tmp, TYPING_PATH)
    except Exception:
        pass


def heartbeat_watcher():
    """Prove to the bridge Worker that Muse is awake, from the listener
    itself every 20s. Do NOT rely only on a periodic hook/cron heartbeat:
    if that polling pauses >75s during a long agent turn, the Worker's
    watchdog wrongly re-arms the webhook mid-conversation and status
    messages claim Muse was asleep while she was talking. Listener
    alive = awake. No BRIDGE_URL/QUEUE_SECRET = heartbeat disabled."""
    bridge = os.environ.get("BRIDGE_URL", "").rstrip("/")
    secret = os.environ.get("QUEUE_SECRET", "")
    if not bridge or not secret:
        return
    while True:
        try:
            req = urllib.request.Request(
                bridge + "/heartbeat", data=b"", method="POST",
                headers={"Authorization": f"Bearer {secret}",
                         "User-Agent": "Mozilla/5.0"})
            urllib.request.urlopen(req, timeout=10).read()
        except Exception:
            pass
        time.sleep(20)


def queue_claimer():
    """Take the local queue away once the wake hook has woken an agent.

    A hook that re-wakes while the queue file still sits there (or when a
    new message changes its signature, old+new items together) spawns
    parallel workers that each reply to the same message. Once hook state
    shows a wake for exactly this queue signature and the file has been
    quiet a few seconds, move it to claimed-*.jsonl beside QUEUE_PATH; new
    messages then start a fresh queue with only themselves. A claimed
    batch with no recorded reply returns to the queue after 15 minutes so
    the hook re-wakes; a replied batch is archived as processing-*.jsonl.
    """
    if not HOOK_STATE_DIR:
        return
    queue_dir = os.path.dirname(os.path.abspath(QUEUE_PATH))
    while True:
        try:
            now = time.time()
            if os.path.exists(QUEUE_PATH) and os.path.getsize(QUEUE_PATH) > 0:
                mtime = os.path.getmtime(QUEUE_PATH)
                if now - mtime >= 6:
                    sig = hashlib.sha256(
                        open(QUEUE_PATH, "rb").read()).hexdigest()[:16]
                    try:
                        last_sig = open(os.path.join(
                            HOOK_STATE_DIR, "last_local_sig")).read().strip()
                        wake_ts = int(open(os.path.join(
                            HOOK_STATE_DIR, "last_local_wake_ts")).read().strip())
                    except Exception:
                        last_sig, wake_ts = "", 0
                    if sig == last_sig and wake_ts >= mtime - 2:
                        os.replace(QUEUE_PATH, os.path.join(
                            queue_dir, f"claimed-{int(now)}-{sig}.jsonl"))
            try:
                replied = {str(json.loads(line).get("for"))
                           for line in open(REPLIED_PATH) if line.strip()}
            except Exception:
                replied = set()
            for path in glob.glob(os.path.join(queue_dir, "claimed-*.jsonl")):
                ids = []
                try:
                    for line in open(path):
                        if line.strip():
                            mid = json.loads(line).get("message_id")
                            if mid is not None:
                                ids.append(str(mid))
                except Exception:
                    pass
                # Archive only once the batch's newest message has its
                # reply (one reply answers the batch under the max id);
                # "any replied" could archive unanswered later messages.
                newest = None
                if ids:
                    try:
                        newest = str(max(int(i) for i in ids))
                    except ValueError:
                        newest = ids[-1]
                if newest is not None and newest in replied:
                    os.replace(path, os.path.join(
                        queue_dir,
                        f"processing-{int(now)}-{os.path.basename(path)[8:]}"))
                elif now - os.path.getmtime(path) >= 900 and (
                        not os.path.exists(QUEUE_PATH)
                        or os.path.getsize(QUEUE_PATH) == 0):
                    os.replace(path, QUEUE_PATH)
                    os.utime(QUEUE_PATH, None)
        except Exception:
            pass
        time.sleep(2)


def typing_watcher():
    """Refresh the Telegram typing indicator every 4s while TYPING_PATH
    exists and has not expired. No file = no typing, ever."""
    while True:
        try:
            if os.path.exists(TYPING_PATH):
                info = json.load(open(TYPING_PATH))
                if time.time() < float(info.get("expires") or 0):
                    api("sendChatAction",
                        {"chat_id": info["chat_id"], "action": "typing"},
                        timeout=15)
                else:
                    os.unlink(TYPING_PATH)
        except Exception:
            pass
        time.sleep(4)


def handle_message(msg):
    sender = msg.get("from") or {}
    if sender.get("id") != ALLOWED:
        return  # allowlist: ignore everyone else completely
    # Instant typing indicator, before any file download or queueing delay.
    # Stays on until send-telegram.py delivers the reply (deletes the file)
    # or the 180s expiry passes; taking the item off the queue is NOT the
    # end, because composing the reply is still in progress.
    arm_typing(msg["chat"]["id"], msg.get("message_id"))
    # Live-status message inside the chat (Telegram has no custom top
    # status text): edited at milestones, deleted when the reply lands.
    try:
        # Delete the previous live-status first: rapid consecutive messages
        # must not stack stale status bubbles that the sender can no longer
        # delete (STATUS_PATH only tracks the newest one).
        try:
            old = json.load(open(STATUS_PATH))
            if old.get("status_message_id"):
                api("deleteMessage",
                    {"chat_id": msg["chat"]["id"],
                     "message_id": old["status_message_id"]}, timeout=10)
        except Exception:
            pass
        out = api("sendMessage",
                  {"chat_id": msg["chat"]["id"],
                   "text": "⏳ پیامت رسید، دارم جواب می‌دم…"}, timeout=15)
        sid = (out.get("result") or {}).get("message_id")
        if sid:
            parent = os.path.dirname(os.path.abspath(STATUS_PATH))
            os.makedirs(parent, exist_ok=True)
            with open(STATUS_PATH, "w") as f:
                json.dump({"chat_id": msg["chat"]["id"],
                           "status_message_id": sid,
                           "for_message_id": msg.get("message_id")}, f)
    except Exception:
        pass
    item = {"kind": "message", "message_id": msg.get("message_id"),
            "chat_id": msg["chat"]["id"], "user_id": sender["id"],
            "username": sender.get("username"),
            "text": msg.get("text") or msg.get("caption") or "",
            "ts": msg.get("date") or int(time.time())}
    for field in ("document", "photo", "video", "audio", "voice"):
        if field in msg:
            att = msg[field][-1] if field == "photo" else msg[field]
            item["attachment"] = field
            item["file_id"] = att.get("file_id")
            item["file_size"] = att.get("file_size")
            if (att.get("file_size") or 0) > MAX_FILE:
                item["file_error"] = "over 20MB, not downloaded"
            else:
                path, err = download_file(att["file_id"], att.get("file_name"))
                item["file_path"] = path
                if err:
                    item["file_error"] = err
            break
    enqueue(item)


def main():
    lock = open(STATE_PATH + ".lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("another listener instance is running; exiting", flush=True)
        return 0
    threading.Thread(target=typing_watcher, daemon=True).start()
    threading.Thread(target=heartbeat_watcher, daemon=True).start()
    threading.Thread(target=queue_claimer, daemon=True).start()
    offset = load_offset()
    print(f"listener up, offset={offset}", flush=True)
    backoff = 2
    while True:
        try:
            resp = api("getUpdates",
                       {"offset": offset, "timeout": 50,
                        "allowed_updates": json.dumps(["message"])})
            if not resp.get("ok"):
                desc = str(resp.get("description") or "")
                if "Conflict" in desc or "webhook" in desc:
                    print(f"webhook conflict, exiting: {desc}", flush=True)
                    return 0
                raise RuntimeError(f"getUpdates not ok: {desc}")
            backoff = 2
            for upd in resp.get("result") or []:
                offset = max(offset, upd["update_id"] + 1)
                if "message" in upd:
                    handle_message(upd["message"])
            save_offset(offset)
        except Exception as e:  # network hiccup: back off, never die silently
            print(f"poll error: {e}; retry in {backoff}s", flush=True)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


if __name__ == "__main__":
    sys.exit(main())
