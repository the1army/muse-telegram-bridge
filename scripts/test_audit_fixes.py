#!/usr/bin/env python3
"""Dry regression tests for the 1.9.24 independent-audit fixes.

No Telegram/network contact: transports are fakes, state is a temp dir.
Run: python3 scripts/test_audit_fixes.py
"""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
ROOT = tempfile.mkdtemp(prefix="bridge-audit-fixes-")
STATE = os.path.join(ROOT, "state")
os.makedirs(STATE)
os.environ.update({
    "ALLOWED_USER_ID": "111",
    "BRIDGE_DIR": ROOT,
    "QUEUE_PATH": os.path.join(STATE, "queue.jsonl"),
    "STATE_PATH": os.path.join(STATE, "listener-state.json"),
    "INBOX_DIR": os.path.join(ROOT, "inbox"),
    "TYPING_PATH": os.path.join(STATE, "typing.json"),
    "STATUS_PATH": os.path.join(STATE, "status.json"),
    "REPLIED_PATH": os.path.join(STATE, "replied.jsonl"),
})
os.environ.pop("BRIDGE_STATE_DIR", None)

PASS, FAIL = [], []
def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name +
          (f" :: {detail}" if detail and not cond else ""))

def load(name, filename):
    spec = importlib.util.spec_from_file_location(
        name, os.path.join(HERE, filename))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

S = load("send_audit", "send-telegram.py")
L = load("listener_audit", "listener.py")
T0 = 1_800_000_000.0

# 1. unanswered definition: ambiguous/failed-cap terminal, sending counts
for state, terminal in [("ambiguous_held", True), ("sent", True),
                        ("failed-terminal", True), ("cancelled", True),
                        ("held_access", False), ("rate_limited", False),
                        ("failed_retryable", False)]:
    with open(os.path.join(STATE, "send-attempts.jsonl"), "w") as f:
        f.write(json.dumps({"for": "50", "state": state, "ts": T0}) + "\n")
    check(f"terminal[{state}]={terminal}",
          ("50" in L._terminal_attempt_ids(STATE)) == terminal)
with open(os.path.join(STATE, "send-attempts.jsonl"), "w") as f:
    f.write(json.dumps({"for": "50", "state": "sending", "phase": "dispatching",
                        "ts": time.time(), "deadline": time.time() + 120}) + "\n")
check("fresh sending counts unanswered",
      "50" not in L._terminal_attempt_ids(STATE))
with open(os.path.join(STATE, "send-attempts.jsonl"), "w") as f:
    for _ in range(3):
        f.write(json.dumps({"for": "50", "state": "failed", "ts": T0}) + "\n")
check("failed at cap terminal", "50" in L._terminal_attempt_ids(STATE))

# 2. permanent vs escalating access/retryable
out = S._classify_final_outcome(
    {"ok": False, "error_code": 403,
     "description": "Forbidden: bot was blocked by the user"}, [], now=T0)
check("blocked bot terminal", out["state"] == "failed-terminal")
out = S._classify_final_outcome(
    {"ok": False, "error_code": 401, "description": "Unauthorized"}, [], now=T0)
check("401 terminal", out["state"] == "failed-terminal")
waits = []
attempts = []
for _ in range(7):
    out = S._classify_final_outcome(
        {"ok": False, "error_code": 403, "description": "Forbidden"},
        attempts, now=T0)
    waits.append(out["retry_after"])
    attempts.append({"state": "held_access"})
check("held_access backoff escalates to 3600",
      waits == [30, 60, 120, 300, 900, 3600, 3600], str(waits))
waits = []
attempts = []
for _ in range(7):
    out = S._classify_final_outcome(
        {"ok": False, "error_code": None,
         "_transport": {"kind": "dns", "phase": "pre_dispatch",
                        "ambiguous": False}}, attempts, now=T0)
    waits.append(out["retry_after"])
    attempts.append({"state": "failed_retryable"})
check("retryable backoff escalates to 3600",
      waits == [5, 15, 60, 300, 900, 3600, 3600], str(waits))

# 3. SIGCHLD: no SIG_IGN in listener main; subprocess rc preserved
src = open(os.path.join(HERE, "listener.py")).read()
check("no SIGCHLD SIG_IGN", "signal.SIGCHLD, signal.SIG_IGN" not in src)
rc = subprocess.run([sys.executable, "-c", "import sys; sys.exit(7)"]).returncode
check("subprocess rc=7 preserved", rc == 7)

# 4/5. delete: exact not-found only; chat-not-found/permanent terminal
for mod, label in [(L, "listener"), (S, "send")]:
    check(f"{label} exact not-found",
          mod._delete_not_found({"error_code": 400, "description":
              "Bad Request: message to delete not found"}))
    check(f"{label} chat not found not success",
          not mod._delete_not_found({"error_code": 400, "description":
              "Bad Request: chat not found"}))
    check(f"{label} chat not found permanent",
          mod._delete_permanent({"error_code": 400, "description":
              "Bad Request: chat not found"}))
    check(f"{label} cant-delete permanent",
          mod._delete_permanent({"error_code": 400, "description":
              "Bad Request: message can't be deleted"}))

# delete pending cap: permanent error drops pending, no status_deleted
calls = []
L.api = lambda method, params=None, timeout=10: (
    calls.append(method) or {"ok": False, "error_code": 400,
    "description": "Bad Request: message can't be deleted"})
out = L._delete_message_tracked(111, 999, for_id="50", now=T0, force=True)
check("permanent delete terminal, not ok",
      out.get("delete_terminal") and not out.get("ok"))
check("permanent delete pending cleared",
      L._read_delete_pending() == [])

# 6. cleanup ranges preserve gaps
replied = os.path.join(STATE, "replied.jsonl")
old = int(time.time()) - 40 * 86400
with open(replied, "w") as f:
    for mid in (2, 3, 5):
        f.write(json.dumps({"for": str(mid), "ts": old}) + "\n")
removed = L.cleanup_retention()
rep, through = L._read_replied(replied)
check("cleanup removed 3 old", removed >= 3, str(removed))
check("ranges keep 2,3,5 replied",
      all(L._is_replied(str(i), rep, through) for i in (2, 3, 5)))
check("gap 4 not replied", not L._is_replied("4", rep, through))
lines = [l for l in open(replied) if l.strip()]
check("replied compacted to 1 range line", len(lines) == 1, str(lines))
removed2 = L.cleanup_retention()
rep2, through2 = L._read_replied(replied)
check("cleanup idempotent, gap still open",
      not L._is_replied("4", rep2, through2)
      and L._is_replied("5", rep2, through2))

# 7. force-text source guard
ssrc = open(os.path.join(HERE, "send-telegram.py")).read()
check("force-text never voice branch",
      'if kind == "voice":  # --force-text' in ssrc)

# 8. attempts path canonical with split layout
os.environ["QUEUE_PATH"] = os.path.join(STATE, "queue.jsonl")
check("attempts path = queue state dir",
      S._attempts_path("/elsewhere/replied.jsonl")
      == os.path.join(STATE, "send-attempts.jsonl"))

# 18. tinyasr socket default
tsrc = open(os.path.join(HERE, "transcribe-tinyasr.py")).read()
check("tinyasr default state is bridge state",
      'os.path.join(os.path.dirname(HERE), "state")' in tsrc)

# Ava remaining: two-phase command, corrupt replied, shadow opt-in
check("command begin first", L._command_begin(9001) is False)
check("command in-progress lease blocks", L._command_begin(9001) is True)
L._command_done(9001)
check("command done blocks", L._command_begin(9001) is True)
with open(replied, "w") as f:
    f.write('{"for":"60","ts":"x"}\n{"for":"61","ts":123}\nnot json\n')
rep, through = L._read_replied(replied)
check("corrupt replied line does not stop read",
      "60" in rep and "61" in rep)
lsrc = open(os.path.join(HERE, "listener.py")).read()
check("shadow opt-in only", 'BRIDGE_STT_SHADOW", "0") != "1"' in lsrc)
check("shadow stores no text", 'rec["tiny_text"]' not in lsrc)
check("held name uuid", "held-{int(now)}-{epoch}-{uuid" in lsrc)
check("gemini 400 not bad key",
      "return self.code in (401, 403)" in ssrc)
check("photo 10MB downgrade", "10 * 1024 * 1024" in ssrc)
wsrc = open(os.path.join(HERE, "..", "worker.js")).read()
check("worker reactions table", "pending_reactions(reply_for" in wsrc)
check("worker queue claim lease", "claimed_until" in wsrc)
check("worker smtp timeout", "smtp timeout" in wsrc)
check("worker delete_pending", "delete_pending(chat_id" in wsrc)
check("worker alarm stamp", "alarm_last_tick" in wsrc)

print(f"\n{len(PASS)} pass / {len(FAIL)} fail")
sys.exit(1 if FAIL else 0)
