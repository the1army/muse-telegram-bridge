#!/usr/bin/env python3
"""Dry tests for 1.9.17: awake reaction/callback intake + held bubble.

(1) A message_reaction and a callback_query update go through the real
    main() getUpdates loop: both queue exactly once (rx-<update_id>,
    cb-<update_id>), the callback is answered with answerCallbackQuery,
    and nothing lands in dead-letter. (Regression: the loop passed an
    undefined name instead of None, so both update kinds errored into
    dead-letter while awake.)
(2) A held batch's status bubble survives the orphan sweep: the held
    marker (held/held_at) is stamped atomically when the batch is
    held, and the 120s grace runs from held_at, not from the status
    file's old mtime.
No Telegram message is sent: listener.api is faked.
Run: python3 scripts/test_awake_reaction_callback_held.py
"""
import importlib.util
import json
import os
import sys
import tempfile
import time

ROOT = tempfile.mkdtemp(prefix="bridge-awake-held-test-")
STATE = os.path.join(ROOT, "state")
os.makedirs(STATE)
os.environ.update({
    "ALLOWED_USER_ID": "111",
    "QUEUE_PATH": os.path.join(STATE, "queue.jsonl"),
    "STATE_PATH": os.path.join(STATE, "listener-state.json"),
    "INBOX_DIR": os.path.join(ROOT, "inbox"),
    "TYPING_PATH": os.path.join(STATE, "typing.json"),
    "STATUS_PATH": os.path.join(STATE, "status.json"),
    "REPLIED_PATH": os.path.join(STATE, "replied.jsonl"),
    "TG_LISTENER_CHILD": "1",
})
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
spec = importlib.util.spec_from_file_location(
    "listener", os.path.join(HERE, "listener.py"))
L = importlib.util.module_from_spec(spec)
spec.loader.exec_module(L)
import bridge_locks as LOCKS

PASS = []
FAIL = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name +
          (f" :: {detail}" if detail and not cond else ""))


API_CALLS = []
UPDATES = [
    {"update_id": 1001,
     "message_reaction": {
         "chat": {"id": 111, "type": "private"},
         "user": {"id": 111, "username": "owner"},
         "message_id": 500, "date": int(time.time()),
         "old_reaction": [],
         "new_reaction": [{"type": "emoji", "emoji": "❤️"}]}},
    {"update_id": 1002,
     "callback_query": {
         "id": "cbq-1", "from": {"id": 111, "username": "owner"},
         "data": "choice:yes",
         "message": {"message_id": 501,
                     "chat": {"id": 111, "type": "private"},
                     "reply_markup": {"inline_keyboard": [[
                         {"text": "بله", "callback_data": "choice:yes"}]]}}}},
]
_polls = [0]


def fake_api(method, params=None, timeout=70):
    API_CALLS.append((method, params or {}))
    if method == "getUpdates":
        _polls[0] += 1
        if _polls[0] == 1:
            return {"ok": True, "result": UPDATES}
        raise KeyboardInterrupt  # stop the loop after one real poll
    if method == "sendMessage":
        return {"ok": True, "result": {"message_id": 999}}
    return {"ok": True, "result": True}


L.api = fake_api
for _name in ("typing_watcher", "tinyasr_watcher", "heartbeat_watcher",
              "queue_claimer", "usage_watcher", "cf_drain_watcher",
              "drain_cf_queue", "ensure_bot_menu",
              "ensure_typing_process"):
    setattr(L, _name, lambda *a, **k: None)

try:
    L.main()
    check("main loop stopped by test interrupt", False)
except KeyboardInterrupt:
    check("main loop stopped by test interrupt", True)

queue_path = os.environ["QUEUE_PATH"]
items = [json.loads(line) for line in open(queue_path) if line.strip()] \
    if os.path.exists(queue_path) else []
by_key = {str(i.get("reply_for")): i for i in items}
check("reaction queued once via main loop",
      by_key.get("rx-1001", {}).get("kind") == "reaction",
      f"queue={items}")
check("callback queued once via main loop",
      by_key.get("cb-1002", {}).get("kind") == "callback",
      f"queue={items}")
check("exactly two queue items", len(items) == 2, f"len={len(items)}")
answers = [p for m, p in API_CALLS if m == "answerCallbackQuery"]
check("answerCallbackQuery sent once for the press",
      len(answers) == 1 and answers[0].get("callback_query_id") == "cbq-1",
      f"answers={answers}")
dead = os.path.join(STATE, "dead-letter.jsonl")
check("no dead-letter from reaction/callback",
      not os.path.exists(dead) or not open(dead).read().strip())
offset = json.load(open(os.environ["STATE_PATH"])).get("offset")
check("offset advanced past both updates", offset == 1003,
      f"offset={offset}")

# --- held bubble: old mtime must not sweep the held notice ---
API_CALLS.clear()
status_path = os.environ["STATUS_PATH"]
typing_path = os.environ["TYPING_PATH"]
with open(status_path, "w") as f:
    json.dump({"chat_id": 111, "status_message_id": 701,
               "for_message_id": 700}, f)
with open(typing_path, "w") as f:
    json.dump({"chat_id": 111, "message_id": 700,
               "expires": int(time.time()) + 900}, f)
old = time.time() - 1000
os.utime(status_path, (old, old))

before = time.time()
L._stop_held_indicators(700, "worker_timeout", 2)
info = json.load(open(status_path))
check("held marker stamped on status",
      info.get("held") is True
      and before - 1 <= float(info.get("held_at") or 0) <= time.time() + 1,
      f"info={info}")
check("held reason/retries recorded",
      info.get("held_reason") == "worker_timeout"
      and info.get("held_retries") == 2)
edits = [p for m, p in API_CALLS if m == "editMessageText"]
check("held notice edited onto the same bubble",
      len(edits) == 1 and edits[0].get("message_id") == 701
      and "نگه داشته شد" in str(edits[0].get("text") or ""),
      f"edits={edits}")
check("held typing stopped", not os.path.exists(typing_path))

# Even if the file mtime is old again, the sweep keeps the held bubble.
os.utime(status_path, (old, old))
swept = L._sweep_orphan_indicators(111)
check("held bubble survives orphan sweep with old mtime",
      os.path.exists(status_path) and swept == 0,
      f"swept={swept} exists={os.path.exists(status_path)}")
check("no deleteMessage for held bubble",
      not [1 for m, _ in API_CALLS if m == "deleteMessage"])
check("orphan_due false inside held grace",
      not LOCKS.orphan_due(status_path, owner_active=False,
                           now=float(info["held_at"]) + 119))
check("orphan_due true after held grace from held_at",
      LOCKS.orphan_due(status_path, owner_active=False,
                       now=float(info["held_at"]) + 121))

# Held marker without held_at: retained (fail safe), never swept on mtime.
with open(status_path, "w") as f:
    json.dump({"chat_id": 111, "status_message_id": 701,
               "for_message_id": 700, "held": True}, f)
os.utime(status_path, (old, old))
check("held without held_at retained",
      not LOCKS.orphan_due(status_path, owner_active=False))

# Non-held orphan behaviour unchanged: old mtime still due after grace.
with open(status_path, "w") as f:
    json.dump({"chat_id": 111, "status_message_id": 701,
               "for_message_id": 700}, f)
os.utime(status_path, (old, old))
check("plain orphan still due after grace",
      LOCKS.orphan_due(status_path, owner_active=False))
check("owner-active bubble still retained",
      not LOCKS.orphan_due(status_path, owner_active=True))

print(f"awake reaction/callback + held: {len(PASS)} pass / {len(FAIL)} fail")
sys.exit(1 if FAIL else 0)
