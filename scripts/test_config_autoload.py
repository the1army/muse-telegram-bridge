#!/usr/bin/env python3
"""Dry test for config.env autoload + fail-open timing (1.9.14; checkpoints 1.9.20).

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
     without hanging, so fail-open handling can proceed;
  5. hook protocol payload and worker wake payload carry the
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

        # 1b: 1.9.20 checkpoints via timing-mark, empty environment
        for stage in ("context_ready", "tools_done", "answer_ready"):
            r, dt = run(script, ["timing-mark", "111222333", "--for", "646",
                                 "--stage", stage], empty_env)
            out = {}
            try:
                out = json.loads(r.stdout.strip().splitlines()[-1])
            except Exception:
                pass
            check(f"empty-env timing-mark {stage} ok+recorded",
                  r.returncode == 0 and out.get("ok") is True
                  and out.get("recorded") is True and dt < 5,
                  f"rc={r.returncode} out={r.stdout!r} dt={dt:.2f}")
        stages = [json.loads(l).get("stage")
                  for l in open(timing_log) if l.strip()]
        check("checkpoint stages in order",
              stages == ["first_action", "context_ready", "tools_done",
                         "answer_ready"], f"stages={stages}")
        # duplicate checkpoint: ok (fail-open) but not recorded again
        r, _ = run(script, ["timing-mark", "111222333", "--for", "646",
                            "--stage", "context_ready"], empty_env)
        out = json.loads(r.stdout.strip().splitlines()[-1])
        check("duplicate timing-mark ok, recorded=false",
              r.returncode == 0 and out.get("ok") is True
              and out.get("recorded") is False, f"out={out!r}")
        # invalid stage refused fast; first_action not a mark stage
        for bad in ("bogus", "first_action", "reserve"):
            r, dt = run(script, ["timing-mark", "111222333", "--for", "646",
                                 "--stage", bad], empty_env)
            check(f"timing-mark --stage {bad} refused fast",
                  r.returncode != 0 and dt < 5 and "timing-mark" in r.stdout,
                  f"rc={r.returncode} out={r.stdout!r}")
        # non-owner + unknown --for stay closed for timing-mark
        r, _ = run(script, ["timing-mark", "555000111", "--for", "646",
                            "--stage", "tools_done"], empty_env)
        check("timing-mark non-owner refused",
              r.returncode != 0 and "allowlisted" in r.stdout)
        r, dt = run(script, ["timing-mark", "111222333", "--for", "424242",
                             "--stage", "tools_done"], empty_env)
        check("timing-mark unknown --for fails fast",
              r.returncode != 0 and dt < 5)
        recs = [json.loads(l) for l in open(timing_log) if l.strip()]
        check("stage rows have no text fields",
              all(set(x) == {"ids", "retry", "stage", "ts", "dt"}
                  for x in recs))

        # 1c: 1.9.22 per-tool timing via timing-tool, empty env
        for phase, extra in (("start", []),
                             ("end", ["--outcome", "ok"])):
            r, dt = run(script, ["timing-tool", "111222333",
                                 "--for", "646", "--tool", "muse.exec",
                                 "--call", "c1", "--phase", phase]
                        + extra, empty_env)
            out = {}
            try:
                out = json.loads(r.stdout.strip().splitlines()[-1])
            except Exception:
                pass
            check(f"empty-env timing-tool {phase} ok+recorded",
                  r.returncode == 0 and out.get("ok") is True
                  and out.get("recorded") is True and dt < 5,
                  f"rc={r.returncode} out={r.stdout!r} dt={dt:.2f}")
            if phase == "end":
                check("timing-tool end duration numeric",
                      isinstance(out.get("duration"), (int, float))
                      and out["duration"] >= 0)
        recs = [json.loads(l) for l in open(timing_log) if l.strip()]
        tool_recs = [x for x in recs
                     if x.get("stage") in ("tool_start", "tool_end")]
        check("tool rows named with duration",
              len(tool_recs) == 2
              and all(x.get("tool") == "muse.exec"
                      and x.get("call") == "c1" for x in tool_recs)
              and tool_recs[1].get("outcome") == "ok"
              and isinstance(tool_recs[1].get("duration"),
                             (int, float)))
        r, _ = run(script, ["timing-tool", "555000111", "--for", "646",
                            "--tool", "muse.exec", "--call", "c2",
                            "--phase", "start"], empty_env)
        check("timing-tool non-owner refused",
              r.returncode != 0 and "allowlisted" in r.stdout)
        r, dt = run(script, ["timing-tool", "111222333",
                             "--for", "424242", "--tool", "muse.exec",
                             "--call", "c2", "--phase", "start"],
                    empty_env)
        check("timing-tool unknown --for fails fast",
              r.returncode != 0 and dt < 5)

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

        # 5: structured bridge_protocol carries timing order + fail-open data
        hook = open(os.path.join(ROOT, "scripts", "hook-check.sh"),
                    encoding="utf-8").read()
        check("hook payload is structured bridge_protocol, no instruction field",
              "'bridge_protocol': {" in hook
              and "'instruction': '" not in hook
              and "'order': ['first_action','context_ready','tools_done','answer_ready']" in hook)
        check("hook protocol fail-open data",
              "'attempts_per_stage': 1" in hook
              and "'on_any_result': 'continue_without_retry_or_debug'" in hook
              and "'stored_fields': ['stage','tool','call','duration','outcome']" in hook
              and "'per_tool':" in hook
              and "timing-tool" in hook
              and "immediately_before_each_non_send_tool_or_check" in hook
              and "immediately_after_it_with_same_call_id" in hook)
        check("hook protocol first_action position",
              "'position': 'before_other_calls'" in hook
              and "timing-first-action" in hook)
        i_first = hook.find("timing-first-action")
        i_ctx = hook.find("'--stage','context_ready'")
        i_tools = hook.find("'--stage','tools_done'")
        i_ans = hook.find("'--stage','answer_ready'")
        i_reply = hook.find("'reply': {")
        check("hook checkpoints after first_action, in order, before reply data",
              0 < i_first < i_ctx < i_tools < i_ans < i_reply,
              f"{i_first} {i_ctx} {i_tools} {i_ans} {i_reply}")
        check("hook checkpoint triggers recorded",
              "context_decided_or_no_extra_context_needed" in hook
              and "last_non_send_work_finished_or_none" in hook
              and "final_ready_immediately_before_send" in hook)
        worker = open(os.path.join(ROOT, "worker.js"),
                      encoding="utf-8").read()
        check("worker wake email is event data without timing ids",
              "timing_ids_in_this_email: none" in worker
              and "stage_data_source: local_hook_payload" in worker
              and "timing-first-action <chat_id>" not in worker)
        check("worker version 1.9.28",
              'BRIDGE_VERSION = "1.9.28"' in worker)
        check("VERSION 1.9.28",
              open(os.path.join(ROOT, "VERSION")).read().strip()
              == "1.9.28")

        # 6: 1.9.27 listener + typing_refresher self-load config.env.
        # Regression: watchdog spawn with bare env died instantly with
        # "ALLOWED_USER_ID env var is required" (84x in live log),
        # heartbeat stale, webhook armed, message stuck in cloud queue.
        for name in ("listener.py", "typing_refresher.py",
                     "bridge_timing.py", "bridge_locks.py"):
            shutil.copy(os.path.join(ROOT, "scripts", name),
                        os.path.join(scripts, name))
        with open(os.path.join(tmp, "config.env"), "a") as f:
            f.write('export STATE_PATH="$BRIDGE_DIR/state/listener-state.json"\n'
                    'export TELEGRAM_CRED=custom.nonexistent-test\n'
                    'export BRIDGE_URL="https://127.0.0.1:9"\n')
        import signal as _signal
        proc = subprocess.Popen(
            [sys.executable, os.path.join(scripts, "listener.py")],
            env=empty_env, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, start_new_session=True)
        time.sleep(4)
        alive = proc.poll() is None
        try:
            os.killpg(proc.pid, _signal.SIGTERM)
        except Exception:
            pass
        try:
            out_listener, _ = proc.communicate(timeout=5)
        except Exception:
            try:
                os.killpg(proc.pid, _signal.SIGKILL)
            except Exception:
                pass
            out_listener, _ = proc.communicate()
        check("empty-env listener stays up (config self-loaded)", alive,
              f"out={out_listener[:300]!r}")
        check("empty-env listener no ALLOWED_USER_ID error",
              "ALLOWED_USER_ID env var is required" not in out_listener)
        check("empty-env listener supervisor lock in config state dir",
              os.path.exists(os.path.join(
                  state, "listener-state.json.supervisor.lock")))
        # typing_refresher with empty env + no typing file exits clean
        r, dt = run(os.path.join(scripts, "typing_refresher.py"), [],
                    empty_env)
        check("empty-env typing_refresher clean exit",
              r.returncode == 0 and dt < 10,
              f"rc={r.returncode} err={r.stderr[:200]!r}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print(f"RESULT {PASS}/{FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
