#!/usr/bin/env python3
"""Dry tests for 1.9.11 worker timeout / lease-gap recovery.

No Telegram message is sent: listener.api is faked and the
worker-failed command only writes a local marker file.
Run: python3 scripts/test_worker_timeout_recovery.py
"""
import fcntl
import glob
import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

ROOT = tempfile.mkdtemp(prefix="bridge-recovery-test-")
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
})
HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "listener", os.path.join(HERE, "listener.py"))
L = importlib.util.module_from_spec(spec)
spec.loader.exec_module(L)

API_CALLS = []
L.api = lambda method, params=None, timeout=70: (
    API_CALLS.append((method, params or {})), {"ok": True})[1]

PASS = []
FAIL = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name +
          (f" :: {detail}" if detail and not cond else ""))


def reset():
    for name in os.listdir(STATE):
        path = os.path.join(STATE, name)
        if os.path.isfile(path):
            os.unlink(path)
    API_CALLS.clear()


def write_jsonl(path, rows):
    with open(path, "w") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def read_jsonl(path):
    if not os.path.exists(path):
        return []
    return [json.loads(line) for line in open(path) if line.strip()]


def claimed(ids, claimed_at, epoch_name=True):
    name = (f"claimed-{int(claimed_at)}-deadbeef.jsonl" if epoch_name
            else "claimed-legacy.jsonl")
    path = os.path.join(STATE, name)
    write_jsonl(path, [{"message_id": i, "reply_for": str(i),
                        "chat_id": 111, "text": "x",
                        "arrived_at": claimed_at - 10} for i in ids])
    if epoch_name:
        json.dump({"claimed_at": int(claimed_at), "lease_secs": 900},
                  open(path + ".lease", "w"))
    return path


def marker(path, ids, reason="worker_failed"):
    json.dump({"ids": [str(i) for i in ids], "reason": reason,
               "ts": int(time.time()),
               "claimed_file": os.path.basename(path)},
              open(path + ".failed.json", "w"))


def queue_ids():
    return [str(r.get("reply_for") or r.get("message_id"))
            for r in read_jsonl(L.QUEUE_PATH)]


def claimed_files():
    return glob.glob(os.path.join(STATE, "claimed-*.jsonl"))


def held_files():
    return glob.glob(os.path.join(STATE, "held-*.jsonl"))


T0 = 1_800_000_000

# 1 constants
check("constants 600/900/2",
      (L.WORKER_TIMEOUT_SECONDS, L.LEASE_SECONDS,
       L.MAX_CLAIM_RETRIES) == (600, 900, 2))

# 2/3/4/5/6 timeout path
reset()
p = claimed([100], T0)
orig_sig = hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
L._claimer_cycle(T0 + 599)
check("not due at +599", len(claimed_files()) == 1 and not queue_ids())
due, reason, _ = L.claim_recovery_due(
    p, L._read_jsonl_items(p), T0 + 600, {})
check("due worker_timeout at +600 (lease not expired)",
      due and reason == "worker_timeout")
L._claimer_cycle(T0 + 602)
q = read_jsonl(L.QUEUE_PATH)
check("requeue at +602 retries=1",
      queue_ids() == ["100"] and not claimed_files()
      and L._claim_retries(STATE, ["100"]) == 1
      and q[0]["_recovery"]["retries"] == 1)
check("quiet meta now-4 (no re-imposed 4s wait)",
      abs(q[0]["arrived_at"] - (T0 + 602 - 4)) < 0.01
      and q[0]["arrived_at"] + 4 <= T0 + 602)
new_sig = hashlib.sha256(open(L.QUEUE_PATH, "rb").read()).hexdigest()[:16]
check("recovered queue sig differs (hook dedupe cannot eat re-wake)",
      new_sig != orig_sig)
check("gate open after requeue (no claimed)",
      not claimed_files() and L.unanswered_claimed_count() == 1)

# 7/8 second retry then held, same bubble, typing stopped
def reclaim(now):
    path = os.path.join(STATE, f"claimed-{int(now)}-cafe.jsonl")
    os.replace(L.QUEUE_PATH, path)
    json.dump({"claimed_at": int(now), "lease_secs": 900},
              open(path + ".lease", "w"))
    return path

p = reclaim(T0 + 610)
marker(p, [100])
L._claimer_cycle(T0 + 612)
check("retry 1 requeue retries=2",
      queue_ids() == ["100"]
      and L._claim_retries(STATE, ["100"]) == 2)
p = reclaim(T0 + 620)
json.dump({"chat_id": 111, "message_id": 100,
           "expires": T0 + 1500}, open(L.TYPING_PATH, "w"))
json.dump({"chat_id": 111, "status_message_id": 555,
           "for_message_id": 100}, open(L.STATUS_PATH, "w"))
marker(p, [100])
L._claimer_cycle(T0 + 622)
held = held_files()
sidecar = (json.load(open(held[0] + ".held.json")) if held else {})
check("held after 2 retries: no queue/claimed, gate open",
      len(held) == 1 and not queue_ids() and not claimed_files()
      and L.unanswered_claimed_count() == 0)
check("held sidecar ids/retries/reason",
      sidecar.get("ids") == ["100"] and sidecar.get("retries") == 2
      and sidecar.get("reason") == "worker_failed")
check("held reason edited onto same status bubble",
      len(API_CALLS) == 1 and API_CALLS[0][0] == "editMessageText"
      and API_CALLS[0][1]["message_id"] == 555
      and "نگه داشته شد" in API_CALLS[0][1]["text"])
check("held typing stopped", not os.path.exists(L.TYPING_PATH))
check("held never recorded as replied",
      all(str(r.get("for")) != "100"
          for r in read_jsonl(L.REPLIED_PATH)))

# 9 immediate marker
reset()
p = claimed([101], T0)
marker(p, [101])
L._claimer_cycle(T0 + 62)
check("immediate marker at +60 requeues by +62",
      queue_ids() == ["101"] and not claimed_files())

# 10-13 terminal attempts / replied
# Final-send recovery: terminal attempts archive; unresolved
# sending (expired, unknown phase) / ambiguous become
# ambiguous_held and are never silently archived or requeued.
for state_name in ("failed-terminal", "sent"):
    reset()
    p = claimed([102], T0)
    write_jsonl(os.path.join(STATE, "send-attempts.jsonl"),
                [{"for": "102", "ts": T0, "state": state_name}])
    marker(p, [102])
    L._claimer_cycle(T0 + 700)
    check(f"attempt {state_name} terminal archived, never requeues",
          not queue_ids() and not claimed_files())
for state_name in ("sending", "ambiguous"):
    reset()
    p = claimed([102], T0)
    write_jsonl(os.path.join(STATE, "send-attempts.jsonl"),
                [{"for": "102", "ts": T0, "state": state_name}])
    marker(p, [102])
    L._claimer_cycle(T0 + 700)
    check(f"attempt {state_name} ambiguous_held: claimed kept, "
          "no requeue, no silent archive",
          not queue_ids() and len(claimed_files()) == 1
          and not glob.glob(os.path.join(STATE,
                                         "processing-*.jsonl")))
reset()
p = claimed([103], T0)
write_jsonl(os.path.join(STATE, "send-attempts.jsonl"),
            [{"for": "103", "ts": T0, "state": "failed"}])
marker(p, [103])
L._claimer_cycle(T0 + 62)
check("retryable failed attempt (<3) requeues",
      queue_ids() == ["103"])
reset()
p = claimed([104], T0)
write_jsonl(L.REPLIED_PATH, [{"for": "104", "ts": T0 + 30}])
marker(p, [104])
L._claimer_cycle(T0 + 62)
check("replied never requeues, archived",
      not queue_ids() and not claimed_files()
      and len(glob.glob(os.path.join(STATE, "processing-*.jsonl"))) == 1)

# 14 lone -file vs superseded
reset()
p = claimed([105], T0)
write_jsonl(L.REPLIED_PATH, [{"for": "105-file", "ts": T0 + 100}])
L._claimer_cycle(T0 + 699)
check("lone <id>-file not due before file+600",
      len(claimed_files()) == 1 and not queue_ids())
L._claimer_cycle(T0 + 702)
check("lone <id>-file requeues at file+600",
      queue_ids() == ["105"])
reset()
p = claimed([106], T0)
write_jsonl(L.REPLIED_PATH, [{"for": "106-file", "ts": T0 + 10},
                             {"for": "107", "ts": T0 + 20}])
marker(p, [106])
L._claimer_cycle(T0 + 62)
check("superseded <id>-file never requeues",
      not queue_ids() and not claimed_files())

# 15 cancel tombstone + cancel clears held/attempts
reset()
p = claimed([108], T0)
json.dump({"cancel_before_message_id": 109, "ts": T0},
          open(os.path.join(STATE, "cancel-tombstone.json"), "w"))
marker(p, [108])
L._claimer_cycle(T0 + 62)
check("cancelled batch never requeues",
      not queue_ids() and not claimed_files())
reset()
held_path = os.path.join(STATE, f"held-{T0}-{T0}.jsonl")
write_jsonl(held_path, [{"message_id": 110, "reply_for": "110"}])
json.dump({"ids": ["110"], "retries": 2, "reason": "worker_timeout",
           "ts": T0, "claimed_file": "x"},
          open(held_path + ".held.json", "w"))
json.dump({"110": {"retries": 2, "reason": "worker_timeout",
                   "ts": T0, "ids": ["110"]}},
          open(os.path.join(STATE, "telegram-claim-attempts.json"), "w"))
ids = L.cancel_local_work(111)
check("cancel clears held + sidecar + retry counter",
      ids == ["110"] and not held_files()
      and not os.path.exists(held_path + ".held.json")
      and L._read_claim_attempts(STATE) == {})

# 16 corrupt / foreign marker
reset()
p = claimed([112], T0)
open(p + ".failed.json", "w").write("{corrupt")
L._claimer_cycle(T0 + 62)
check("corrupt marker: no immediate requeue, claimer alive",
      len(claimed_files()) == 1 and not queue_ids())
marker(p, [999])
L._claimer_cycle(T0 + 64)
check("foreign-batch marker: no immediate requeue",
      len(claimed_files()) == 1 and not queue_ids())
L._claimer_cycle(T0 + 602)
check("corrupt/foreign marker still times out at +600",
      queue_ids() == ["112"])

# 17 no lease, no filename epoch, ancient mtime
reset()
p = claimed([113], T0, epoch_name=False)
os.utime(p, (T0 - 100000, T0 - 100000))
L._claimer_cycle(T0 + 5000)
check("claimed without lease: lease stamped, no mtime expiry",
      len(claimed_files()) == 1 and not queue_ids()
      and os.path.exists(p + ".lease"))

# 18 lease backstop reason
reset()
p = claimed([114], T0)
due, reason, _ = L.claim_recovery_due(
    p, L._read_jsonl_items(p), T0 + 900, {})
check("lease_expired at +900", due and reason == "lease_expired")
L._claimer_cycle(T0 + 902)
check("unmarked death requeues via lease backstop",
      queue_ids() == ["114"])

# 19 late reply race
reset()
p = claimed([115], T0)
write_jsonl(L.REPLIED_PATH, [{"for": "115", "ts": T0 + 601}])
L._claimer_cycle(T0 + 602)
check("late reply before recovery: archive, no duplicate wake",
      not queue_ids() and not claimed_files()
      and len(read_jsonl(L.REPLIED_PATH)) == 1)

# 20 merge with newer queued message, arrival order, exact-for newest
reset()
write_jsonl(L.QUEUE_PATH, [{"message_id": 200, "reply_for": "200",
                            "chat_id": 111, "arrived_at": T0 + 500}])
p = claimed([116], T0)
marker(p, [116])
L._claimer_cycle(T0 + 602)
check("recovered batch merges ahead of newer, newest key is newer",
      queue_ids() == ["116", "200"]
      and L._batch_key(read_jsonl(L.QUEUE_PATH)) == "200")

# 21/22 restart persistence, exactly one requeue
reset()
p = claimed([117], T0)
marker(p, [117])
# (restart = fresh cycle reading only disk state)
L._claimer_cycle(T0 + 62)
sig1 = hashlib.sha256(open(L.QUEUE_PATH, "rb").read()).hexdigest()
L._claimer_cycle(T0 + 64)
L._claimer_cycle(T0 + 66)
check("restart between marker/requeue and requeue/wake: one row",
      queue_ids() == ["117"]
      and hashlib.sha256(
          open(L.QUEUE_PATH, "rb").read()).hexdigest() == sig1)

# 24/25 held bubble newer / missing
reset()
json.dump({"110": {"retries": 2, "reason": "worker_failed",
                   "ts": T0, "ids": ["118"]}},
          open(os.path.join(STATE, "telegram-claim-attempts.json"), "w"))
# counter key must be the batch key; fix it properly:
json.dump({"118": {"retries": 2, "reason": "worker_failed",
                   "ts": T0, "ids": ["118"]}},
          open(os.path.join(STATE, "telegram-claim-attempts.json"), "w"))
p = claimed([118], T0)
json.dump({"chat_id": 111, "message_id": 300,
           "expires": T0 + 1500}, open(L.TYPING_PATH, "w"))
json.dump({"chat_id": 111, "status_message_id": 777,
           "for_message_id": 300}, open(L.STATUS_PATH, "w"))
marker(p, [118])
L._claimer_cycle(T0 + 62)
check("held does not overwrite newer status/typing",
      len(held_files()) == 1 and not API_CALLS
      and os.path.exists(L.TYPING_PATH))
reset()
json.dump({"119": {"retries": 2, "reason": "worker_failed",
                   "ts": T0, "ids": ["119"]}},
          open(os.path.join(STATE, "telegram-claim-attempts.json"), "w"))
p = claimed([119], T0)
marker(p, [119])
L._claimer_cycle(T0 + 62)
check("held with missing bubble recorded, no retry loop",
      len(held_files()) == 1 and not API_CALLS)
L._claimer_cycle(T0 + 64)
check("held stays held exactly once", len(held_files()) == 1)

# 26 lock behaviour: busy replied lock defers, then recovers;
# concurrent enqueue/cancel/cycle without deadlock
reset()
p = claimed([120], T0)
marker(p, [120])
lock_fh = open(L.REPLIED_PATH + ".lock", "a+")
fcntl.flock(lock_fh, fcntl.LOCK_EX)
L._claimer_cycle(T0 + 62)
check("busy replied lock (send in flight) defers recovery",
      len(claimed_files()) == 1 and not queue_ids())
fcntl.flock(lock_fh, fcntl.LOCK_UN)
lock_fh.close()
L._claimer_cycle(T0 + 64)
check("recovery proceeds after replied lock released",
      queue_ids() == ["120"])
reset()
errors = []
def hammer(fn):
    try:
        for _ in range(30):
            fn()
    except Exception as e:  # noqa: BLE001
        errors.append(str(e))
threads = [
    threading.Thread(target=hammer, args=(
        lambda: L.enqueue({"message_id": 500, "reply_for": "500",
                           "chat_id": 111}),)),
    threading.Thread(target=hammer, args=(
        lambda: L._claimer_cycle(T0 + 62),)),
    threading.Thread(target=hammer, args=(
        lambda: L.cancel_local_work(1),)),
]
for t in threads:
    t.start()
for t in threads:
    t.join(timeout=20)
check("concurrent enqueue/cycle/cancel: no deadlock, no errors",
      all(not t.is_alive() for t in threads) and not errors,
      ";".join(errors))

# 27 worker-failed command (subprocess, local marker only)
reset()
p = claimed([121], T0)
env = dict(os.environ)
out = subprocess.run(
    [sys.executable, os.path.join(HERE, "send-telegram.py"),
     "worker-failed", "111", "--for", "121"],
    capture_output=True, text=True, env=env, timeout=30)
rec = (json.load(open(p + ".failed.json"))
       if os.path.exists(p + ".failed.json") else {})
check("worker-failed command writes validated marker",
      out.returncode == 0 and rec.get("ids") == ["121"]
      and rec.get("reason") == "worker_failed"
      and rec.get("claimed_file") == os.path.basename(p),
      out.stdout + out.stderr)
out = subprocess.run(
    [sys.executable, os.path.join(HERE, "send-telegram.py"),
     "worker-failed", "111", "--for", "999"],
    capture_output=True, text=True, env=env, timeout=30)
check("worker-failed refuses unknown --for",
      out.returncode != 0 and "no claimed batch" in out.stdout)
out = subprocess.run(
    [sys.executable, os.path.join(HERE, "send-telegram.py"),
     "worker-failed", "222", "--for", "121"],
    capture_output=True, text=True, env=env, timeout=30)
check("worker-failed refuses non-allowlisted chat",
      out.returncode != 0)
L._claimer_cycle(T0 + 62)
check("command marker drives requeue in one cycle",
      queue_ids() == ["121"])

print(f"\n{len(PASS)} pass, {len(FAIL)} fail")
shutil.rmtree(ROOT, ignore_errors=True)
sys.exit(1 if FAIL else 0)
