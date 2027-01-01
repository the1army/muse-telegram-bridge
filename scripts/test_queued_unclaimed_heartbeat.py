#!/usr/bin/env python3
"""Dry tests for the queued-but-unclaimed heartbeat fix (1.9.28).

A message enqueued locally but not yet claimed by the hook must be
reported in the heartbeat (count + max_id), and enqueue must post an
immediate heartbeat before save_offset can drop Telegram's copy.
No network: urlopen is faked. No Telegram message is sent.
Run: python3 scripts/test_queued_unclaimed_heartbeat.py
"""
import importlib.util
import json
import os
import sys
import tempfile

ROOT = tempfile.mkdtemp(prefix="bridge-queued-test-")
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
    "BRIDGE_URL": "https://example.invalid",
    "QUEUE_SECRET": "test-secret",
})
HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "listener", os.path.join(HERE, "listener.py"))
L = importlib.util.module_from_spec(spec)
spec.loader.exec_module(L)

PASS, FAIL = [], []
def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name +
          (f" :: {detail}" if detail and not cond else ""))

def reset():
    for name in os.listdir(STATE):
        path = os.path.join(STATE, name)
        if os.path.isfile(path):
            os.unlink(path)

def write(path, rows):
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")

Q = os.path.join(STATE, "queue.jsonl")
R = os.path.join(STATE, "replied.jsonl")

# T1 queue-only counts
reset(); write(Q, [{"message_id": 706, "reply_for": "706"}])
check("T1 queue-only count/max", L._unanswered_snapshot() == (1, 706),
      str(L._unanswered_snapshot()))
check("T1 delegates", L.unanswered_claimed_count() == 1
      and L.unanswered_claimed_max_id() == 706)

# T2 queue + replied
reset(); write(Q, [{"message_id": 706, "reply_for": "706"}])
write(R, [{"for": "706", "ts": 1}])
check("T2 queue replied", L._unanswered_snapshot() == (0, 0),
      str(L._unanswered_snapshot()))

# T3 terminal attempt states on the queue batch
reset(); write(Q, [{"message_id": 706, "reply_for": "706"}])
write(os.path.join(STATE, "send-attempts.jsonl"),
      [{"for": "706", "state": "ambiguous", "ts": 1}])
check("T3 queue ambiguous held", L._unanswered_snapshot() == (0, 0),
      str(L._unanswered_snapshot()))
reset(); write(Q, [{"message_id": 706, "reply_for": "706"}])
write(os.path.join(STATE, "send-attempts.jsonl"),
      [{"for": "706", "state": "held_access", "ts": 1}])
check("T3 queue held_access counts", L._unanswered_snapshot() == (1, 706),
      str(L._unanswered_snapshot()))

# T4 claimed + queue
reset()
write(os.path.join(STATE, "claimed-1-a.jsonl"),
      [{"message_id": 706, "reply_for": "706"}])
write(Q, [{"message_id": 707, "reply_for": "707"}])
check("T4 claimed+queue", L._unanswered_snapshot() == (2, 707),
      str(L._unanswered_snapshot()))

# T5 cancel tombstone above the queued id
reset(); write(Q, [{"message_id": 706, "reply_for": "706"}])
write(os.path.join(STATE, "cancel-tombstone.json"), [])
with open(os.path.join(STATE, "cancel-tombstone.json"), "w") as f:
    json.dump({"cancel_before_message_id": 707, "ts": 1}, f)
check("T5 queue cancelled-before", L._unanswered_snapshot() == (0, 0),
      str(L._unanswered_snapshot()))

# T6 enqueue posts an immediate heartbeat with the queued batch,
# and a heartbeat network error never breaks enqueue.
reset()
POSTS = []
class _Resp:
    def read(self): return b"{}"
def fake_urlopen(req, timeout=0):
    POSTS.append(json.loads(req.data.decode()))
    return _Resp()
L.urllib.request.urlopen = fake_urlopen
ok = L.enqueue({"message_id": 706, "reply_for": "706", "kind": "message"})
check("T6 enqueue ok", ok is True)
check("T6 immediate heartbeat", len(POSTS) == 1
      and POSTS[0].get("unanswered_claimed") == 1
      and POSTS[0].get("unanswered_claimed_max_id") == 706, str(POSTS))
def boom_urlopen(req, timeout=0):
    raise OSError("network down")
L.urllib.request.urlopen = boom_urlopen
ok = L.enqueue({"message_id": 707, "reply_for": "707", "kind": "message"})
check("T6 heartbeat failure keeps enqueue", ok is True)
check("T6 both queued counted", L._unanswered_snapshot() == (1, 707),
      str(L._unanswered_snapshot()))

# Duplicate enqueue posts no heartbeat (nothing new preserved).
POSTS.clear()
L.urllib.request.urlopen = fake_urlopen
ok = L.enqueue({"message_id": 707, "reply_for": "707", "kind": "message"})
check("T6 duplicate no heartbeat", ok is False and POSTS == [], str(POSTS))

print(f"\nqueued-unclaimed heartbeat: {len(PASS)} pass / {len(FAIL)} fail")
sys.exit(1 if FAIL else 0)
