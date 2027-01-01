#!/usr/bin/env python3
"""Executable dry tests for hook-check.sh gate + heartbeat (1.9.24).

Fake hook runtime (wake/silent log), fake curl (heartbeat capture),
temp bridge dir. No network, no Telegram message.
Run: python3 scripts/test_hook_gate_heartbeat.py
"""
import json
import os
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
HOOK = os.path.join(HERE, "hook-check.sh")
PASS, FAIL = [], []
def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name +
          (f" :: {detail}" if detail and not cond else ""))

def make_bridge():
    root = tempfile.mkdtemp(prefix="bridge-hook-test-")
    state = os.path.join(root, "state")
    scripts = os.path.join(root, "scripts")
    bindir = os.path.join(root, "bin")
    for d in (state, scripts, bindir):
        os.makedirs(d)
    with open(os.path.join(scripts, "listener.py"), "w") as f:
        f.write("import time; time.sleep(30)\n")
    with open(os.path.join(root, "config.env"), "w") as f:
        f.write(f'export BRIDGE_DIR="{root}"\n')
        f.write(f'export QUEUE_PATH="{state}/queue.jsonl"\n')
        f.write(f'export REPLIED_PATH="{state}/replied.jsonl"\n')
        f.write(f'export STATE_PATH="{state}/listener-state.json"\n')
        f.write('export BRIDGE_URL="https://example.invalid"\n')
    with open(os.path.join(root, "secrets.local.json"), "w") as f:
        json.dump({"QUEUE_SECRET": "test-secret"}, f)
    runtime = os.path.join(root, "runtime.sh")
    with open(runtime, "w") as f:
        f.write('wake() { echo "WAKE $1" >> "$HOOK_LOG"; }\n')
        f.write('silent() { echo "SILENT $1" >> "$HOOK_LOG"; }\n')
    curl = os.path.join(bindir, "curl")
    with open(curl, "w") as f:
        f.write('#!/bin/sh\necho "$@" >> "$CURL_LOG"\n')
    os.chmod(curl, 0o755)
    # fresh poll-ok so backup heartbeat fires
    with open(os.path.join(state, "listener-state.json.poll-ok"), "w") as f:
        f.write(str(int(time.time())))
    return root, state, runtime, bindir

def run_hook(root, state, runtime, bindir):
    hook_state = os.path.join(root, "hook-state")
    os.makedirs(hook_state, exist_ok=True)
    # force heartbeat due + listener restart not due
    with open(os.path.join(hook_state, "last_hb"), "w") as f:
        f.write("0")
    with open(os.path.join(hook_state, "last_listener_restart"), "w") as f:
        f.write(str(int(time.time())))
    env = dict(os.environ)
    env.update({
        "HATCH_HOOK_RUNTIME": runtime,
        "HATCH_HOOK_STATE_DIR": hook_state,
        "HATCH_HOOK_DRY_RUN": "1",
        "BRIDGE_DIR": root,
        "HOOK_LOG": os.path.join(root, "hook.log"),
        "CURL_LOG": os.path.join(root, "curl.log"),
        "PATH": bindir + ":" + env["PATH"],
    })
    for k in ("QUEUE_PATH", "REPLIED_PATH", "STATE_PATH", "BRIDGE_URL"):
        env.pop(k, None)
    # Hold the listener supervisor lock: listener counts as alive.
    lock_path = os.path.join(state, "listener-state.json.supervisor.lock")
    holder = subprocess.Popen(
        ["flock", lock_path, "sleep", "10"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        r = subprocess.run(["bash", HOOK], env=env, capture_output=True,
                           text=True, timeout=60)
    finally:
        holder.kill()
        holder.wait()
    hook_log = ""
    curl_log = ""
    for name, var in (("hook.log", "hook"), ("curl.log", "curl")):
        p = os.path.join(root, name)
        if os.path.exists(p):
            txt = open(p).read()
            if var == "hook":
                hook_log = txt
            else:
                curl_log = txt
    return r, hook_log, curl_log

def heartbeat_count(curl_log):
    for line in curl_log.splitlines():
        if "/heartbeat" in line and "unanswered_claimed" in line:
            start = line.index("{")
            end = line.index("}", start) + 1
            return json.loads(line[start:end])["unanswered_claimed"]
    return None

# Heartbeat matrix: claimed 50, varying attempt state
matrix = [
    ("sending-fresh", [{"for": "50", "state": "sending",
                        "phase": "dispatching", "ts": time.time(),
                        "deadline": time.time() + 120}], 1),
    ("ambiguous_held", [{"for": "50", "state": "ambiguous_held",
                         "ts": time.time()}], 0),
    ("held_access", [{"for": "50", "state": "held_access",
                      "ts": time.time()}], 1),
    ("sent", [{"for": "50", "state": "sent", "ts": time.time()}], 0),
    ("failed-cap", [{"for": "50", "state": "failed",
                     "ts": time.time()}] * 3, 0),
    ("failed-under-cap", [{"for": "50", "state": "failed",
                           "ts": time.time()}], 1),
    ("none", [], 1),
]
for name, attempts, want in matrix:
    root, state, runtime, bindir = make_bridge()
    now = int(time.time())
    with open(os.path.join(state, f"claimed-{now}-abc.jsonl"), "w") as f:
        f.write(json.dumps({"message_id": 50, "reply_for": "50"}) + "\n")
    with open(os.path.join(state, "send-attempts.jsonl"), "w") as f:
        for a in attempts:
            f.write(json.dumps(a) + "\n")
    r, hook_log, curl_log = run_hook(root, state, runtime, bindir)
    got = heartbeat_count(curl_log)
    check(f"heartbeat[{name}]={want}", got == want,
          f"got={got} rc={r.returncode} err={r.stderr[:200]}")

# Gate: fresh unanswered claimed blocks next queue batch (silent)
root, state, runtime, bindir = make_bridge()
now = int(time.time())
with open(os.path.join(state, f"claimed-{now}-abc.jsonl"), "w") as f:
    f.write(json.dumps({"message_id": 50, "reply_for": "50"}) + "\n")
with open(os.path.join(state, "queue.jsonl"), "w") as f:
    f.write(json.dumps({"message_id": 51, "reply_for": "51",
                        "text": "hi", "arrived_at": now - 30,
                        "ts": now - 30}) + "\n")
r, hook_log, curl_log = run_hook(root, state, runtime, bindir)
check("gate closed on fresh claimed", "SILENT" in hook_log
      and "WAKE" not in hook_log, hook_log)

# Gate opens for ambiguous_held: next batch wakes (dry-run)
root, state, runtime, bindir = make_bridge()
now = int(time.time())
with open(os.path.join(state, f"claimed-{now}-abc.jsonl"), "w") as f:
    f.write(json.dumps({"message_id": 50, "reply_for": "50"}) + "\n")
with open(os.path.join(state, "send-attempts.jsonl"), "w") as f:
    f.write(json.dumps({"for": "50", "state": "ambiguous_held",
                        "ts": now}) + "\n")
with open(os.path.join(state, "queue.jsonl"), "w") as f:
    f.write(json.dumps({"message_id": 51, "reply_for": "51",
                        "text": "hi", "arrived_at": now - 30,
                        "ts": now - 30}) + "\n")
r, hook_log, curl_log = run_hook(root, state, runtime, bindir)
check("gate open on ambiguous_held wakes next", "WAKE" in hook_log,
      hook_log + r.stderr[:200])

# 1.9.28 queue-only / claimed+queue / queue-replied heartbeat rows.
# Queue rows are fresh (not yet quiet) so the hook does not claim them
# during the run; only the backup heartbeat content is asserted.
def heartbeat_body(curl_log):
    for line in curl_log.splitlines():
        if "/heartbeat" in line and "unanswered_claimed" in line:
            start = line.index("{")
            end = line.index("}", start) + 1
            return json.loads(line[start:end])
    return {}

for name, claimed, queue, replied, want in [
        ("queue-only", [], [706], [], (1, 706)),
        ("claimed+queue", [706], [707], [], (2, 707)),
        ("queue-replied", [], [706], [706], (0, 0))]:
    root, state, runtime, bindir = make_bridge()
    now = int(time.time())
    for mid in claimed:
        with open(os.path.join(state, f"claimed-{now}-abc.jsonl"), "w") as f:
            f.write(json.dumps({"message_id": mid,
                                "reply_for": str(mid)}) + "\n")
    with open(os.path.join(state, "queue.jsonl"), "w") as f:
        for mid in queue:
            f.write(json.dumps({"message_id": mid, "reply_for": str(mid),
                                "text": "hi", "arrived_at": now,
                                "ts": now}) + "\n")
    with open(os.path.join(state, "replied.jsonl"), "w") as f:
        for mid in replied:
            f.write(json.dumps({"for": str(mid), "ts": now}) + "\n")
    r, hook_log, curl_log = run_hook(root, state, runtime, bindir)
    body = heartbeat_body(curl_log)
    got = (body.get("unanswered_claimed"),
           body.get("unanswered_claimed_max_id"))
    check(f"heartbeat queue[{name}]={want}", got == want,
          f"got={got} rc={r.returncode} err={r.stderr[:200]}")

print(f"\n{len(PASS)} pass / {len(FAIL)} fail")
sys.exit(1 if FAIL else 0)
