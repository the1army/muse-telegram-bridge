#!/usr/bin/env python3
"""Muse Telegram listener: long polling, allowlist-only, local JSONL queue.

Token never appears here: it lives in Secure Vault as custom.telegram-bridge
and is swapped in by the egress proxy via a surrogate URL segment.
Single instance enforced with flock. State/queue under this directory.
"""
import fcntl
import json
import os
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
from dynamic_credentials import dynamic_credential_entry, ensure_allowed_url, read_json_response

HERE = os.path.dirname(os.path.abspath(__file__))
STATE_PATH = os.path.join(HERE, "state", "state.json")
QUEUE_PATH = os.path.join(HERE, "state", "queue.jsonl")
INBOX = os.path.join(HERE, "inbox")
CRED = "custom.telegram-bridge"
HOST = "api.telegram.org"
MAX_FILE = 20 * 1024 * 1024


def api_url(method):
    surrogate = str(dynamic_credential_entry(CRED)["surrogate"]).strip()
    url = f"https://{HOST}/bot{surrogate}/{method}"
    ensure_allowed_url(url, [HOST])
    return url


def api(method, params=None, timeout=70):
    data = urllib.parse.urlencode(params or {}).encode()
    req = urllib.request.Request(api_url(method), data=data)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return read_json_response(resp)


def load_state():
    try:
        return json.load(open(STATE_PATH))
    except Exception:
        return {"offset": 0, "allowed_user_id": None, "pairing_code": None}


def save_state(st):
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(st, f)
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
    size = info["result"].get("file_size") or 0
    if size > MAX_FILE:
        return None, "file over 20MB"
    surrogate = str(dynamic_credential_entry(CRED)["surrogate"]).strip()
    url = f"https://{HOST}/file/bot{surrogate}/{fp}"
    ensure_allowed_url(url, [HOST])
    safe = os.path.basename(name_hint or os.path.basename(fp)) or "file"
    dest = os.path.join(INBOX, f"{int(time.time())}-{safe}")
    with urllib.request.urlopen(url, timeout=120) as resp, open(dest, "wb") as out:
        total = 0
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_FILE:
                out.close()
                os.unlink(dest)
                return None, "file over 20MB"
            out.write(chunk)
    return dest, None


def handle_message(msg, st):
    sender = msg.get("from") or {}
    uid = sender.get("id")
    text = msg.get("text") or msg.get("caption") or ""
    # Pairing: until an allowed user is bound, only a message containing the
    # one-time pairing code (given to the owner in WhatsApp) binds that ID.
    # Everything else is silently ignored: no reply, no queue.
    if not st.get("allowed_user_id"):
        code = st.get("pairing_code")
        if code and uid and code in text:
            st["allowed_user_id"] = uid
            st["pairing_code"] = None
            save_state(st)
            enqueue({"kind": "paired", "user_id": uid,
                     "username": sender.get("username"),
                     "chat_id": msg["chat"]["id"], "ts": int(time.time())})
        return
    if uid != st["allowed_user_id"]:
        return  # allowlist: ignore everyone else completely
    item = {"kind": "message", "message_id": msg.get("message_id"),
            "chat_id": msg["chat"]["id"], "user_id": uid,
            "username": sender.get("username"), "text": text,
            "ts": msg.get("date") or int(time.time())}
    for field in ("document", "photo", "video", "audio", "voice"):
        if field in msg:
            att = msg[field][-1] if field == "photo" else msg[field]
            if (att.get("file_size") or 0) > MAX_FILE:
                item["file_error"] = "over 20MB, not downloaded"
            else:
                path, err = download_file(att["file_id"], att.get("file_name"))
                item["file_path"] = path
                if err:
                    item["file_error"] = err
            item["attachment"] = field
            break
    enqueue(item)


def main():
    lock = open(os.path.join(HERE, "state", "listener.lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("another listener instance is running; exiting", flush=True)
        return 0
    if "--getme" in sys.argv:
        me = api("getMe", timeout=30)
        r = me.get("result") or {}
        print(json.dumps({"ok": me.get("ok"), "id": r.get("id"),
                          "first_name": r.get("first_name"),
                          "username": r.get("username")}, ensure_ascii=False))
        return 0 if me.get("ok") else 1
    st = load_state()
    print(f"listener up, offset={st['offset']} paired={bool(st.get('allowed_user_id'))}", flush=True)
    backoff = 2
    while True:
        try:
            resp = api("getUpdates",
                       {"offset": st["offset"], "timeout": 50,
                        "allowed_updates": json.dumps(["message"])},
                       timeout=70)
            if not resp.get("ok"):
                raise RuntimeError(f"getUpdates not ok: {resp.get('description')}")
            backoff = 2
            for upd in resp.get("result") or []:
                st["offset"] = max(st["offset"], upd["update_id"] + 1)
                if "message" in upd:
                    handle_message(upd["message"], st)
            save_state(st)
        except Exception as e:  # network/proxy hiccup: back off, never die silently
            print(f"poll error: {e}; retry in {backoff}s", flush=True)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


if __name__ == "__main__":
    sys.exit(main())
