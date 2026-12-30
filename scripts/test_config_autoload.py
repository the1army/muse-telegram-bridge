#!/usr/bin/env python3
"""Dry test for 1.9.14 config.env autoload + fail-open timing.

Regression: Msg 646 on one install took 127.084s; execute started 0.046s after
wake but timing-first-action ran with an empty environment (no
config.env loaded, no ALLOWED_USER_ID), the allowlist refused, and
the model spent ~120s (wake->first_action 119.784s) debugging timing.

This test builds a throwaway install layout (config.env at the
install root, scripts/ below it, state/ beside it) and proves, with
a completely empty environment:
  1. timing-first-action succeeds with no manual env/config loading
     and records the first_action stage;
  2. a real environment value wins over config.env (never overwritten);
  3. $BRIDGE_DIR/$HOME expansion inside config.env works;
  4. a timing failure (unknown --for) returns fast and non-zero
     without hanging, so the fail-open instruction can proceed;
  5. hook instruction payload and worker wake payload put the
     first_action command FIRST and state fail-open/no-debug.
No Telegram message is sent; no network is touched.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PASS = 0
FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"PASS {name}")
    else:
        FAIL += 1
        print(f"FAIL {name} {extra}")


def run(script, args, env):
    t0 = time.time()
    r = subprocess.run([sys.executable, script] + args, env=env,
                       capture_output=True, text=True, timeout=30)
    return r, time.time() - t0


def main():
    tmp = tempfile.mkdtemp(prefix="bridge-autoload-test-")
    try:
        scripts = os.path.join(tmp, "scripts")
        state = os.path.join(tmp, "state")
        os.makedirs(scripts)
        os.makedirs(state)
        for name in ("send-telegram.py", "bridge_timing.py",
                     "bridge_locks.py"):
            shutil.copy(os.path.join(ROOT, "scripts", name),
                        os.path.join(scripts, name))
        with open(os.path.join(tmp, "config.env"), "w") as f:
            f.write(
                f'export BRIDGE_DIR="{tmp}"\n'
                'export ALLOWED_USER_ID="111222333"\n'
                'export QUEUE_PATH="$BRIDGE_DIR/state/queue.jsonl"\n'
                'export TYPING_PATH="$BRIDGE_DIR/state/typing.json"\n'
                'export STATUS_PATH="$BRIDGE_DIR/state/status.json"\n'
                'export REPLIED_PATH="$BRIDGE_DIR/state/replied.jsonl"\n'
            )
        with open(os.path.join(state, "claimed-1-test.jsonl"), "w") as f:
            f.write(json.dumps({"message_id": 646, "reply_for": "646",
                                "chat_id": 111222333}) + "\n")
        script = os.path.join(scripts, "send-telegram.py")
        empty_env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}

        # 1: empty environment, no manual config loading
        r, dt = run(script, ["timing-first-action", "111222333",
                             "--for", "646"], empty_env)
        out = {}
        try:
            out = json.loads(r.stdout.strip().splitlines()[-1])
        except Exception:
            pass
        check("empty-env timing-first-action ok",
              r.returncode == 0 and out.get("ok") is True,
              f"rc={r.returncode} out={r.stdout!r} err={r.stderr[:200]!r}")
        check("empty-env timing-first-action fast (<5s)", dt < 5,
              f"dt={dt:.2f}")
        timing_log = os.path.join(state, "telegram-timing.jsonl")
        stages = []
        if os.path.isfile(timing_log):
            for line in open(timing_log):
                if line.strip():
                    stages.append(json.loads(line).get("stage"))
        check("first_action stage recorded", "first_action" in stages,
              f"stages={stages}")

        # 2: real environment wins over config.env
        env2 = dict(empty_env, ALLOWED_USER_ID="999888777")
        r, _ = run(script, ["timing-first-action", "111222333",
                            "--for", "646"], env2)
        check("env ALLOWED_USER_ID not overwritten by config",
              r.returncode != 0 and "allowlisted" in r.stdout,
              f"rc={r.returncode} out={r.stdout!r}")

        # 3: wrong chat still refused with empty env (gate intact)
        r, _ = run(script, ["timing-first-action", "555000111",
                            "--for", "646"], empty_env)
        check("non-owner chat refused (empty env)",
              r.returncode != 0 and "allowlisted" in r.stdout,
              f"rc={r.returncode} out={r.stdout!r}")

        # 4: timing failure is fast (fail-open can proceed at once)
        r, dt = run(script, ["timing-first-action", "111222333",
                             "--for", "424242"], empty_env)
        check("unknown --for fails fast (<5s), no hang",
              r.returncode != 0 and dt < 5, f"rc={r.returncode} dt={dt:.2f}")

        # 5: payloads put first_action FIRST + fail-open wording
        hook = open(os.path.join(ROOT, "scripts", "hook-check.sh"),
                    encoding="utf-8").read()
        i_instr = hook.find("'instruction': '")
        head = hook[i_instr:i_instr + 220] if i_instr >= 0 else ""
        check("hook instruction starts with FIRST ACTION timing",
              head.startswith("'instruction': 'FIRST ACTION")
              and "timing-first-action" in head, head[:120])
        check("hook instruction fail-open no-debug",
              "Timing is fail-open" in hook
              and "do NOT debug it" in hook
              and "never delay the reply" in hook)
        check("hook instruction before any tool/file/memory/search",
              "before any other tool call, file/memory/queue read or search"
              in hook)
        worker = open(os.path.join(ROOT, "worker.js"),
                      encoding="utf-8").read()
        check("worker wake email timing points at hook payload",
              "do not run timing-first-action from this email" in worker
              and "timing-first-action <chat_id>" not in worker
              and "fail-open" in worker)
        check("worker version 1.9.19",
              'BRIDGE_VERSION = "1.9.19"' in worker)
        check("VERSION 1.9.19",
              open(os.path.join(ROOT, "VERSION")).read().strip()
              == "1.9.19")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print(f"RESULT {PASS}/{FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
