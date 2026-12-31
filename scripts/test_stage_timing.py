#!/usr/bin/env python3
"""Dry tests for stage timing (1.9.12; checkpoints 1.9.20). No Telegram, no network."""
import fcntl
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bridge_timing as bt

PASS = FAIL = 0


def check(name, cond):
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
        print("FAIL", name)


def rows(path):
    out = []
    for l in open(path):
        if not l.strip():
            continue
        try:
            out.append(json.loads(l))
        except Exception:
            pass
    return out


with tempfile.TemporaryDirectory() as d:
    path = os.path.join(d, "telegram-timing.jsonl")
    # stage order + dt chain, merged batch claim from latest enqueue
    check("enqueue1", bt.record("enqueue", ["10"], ts=100, path=path))
    check("enqueue2", bt.record("enqueue", ["11"], ts=102, path=path))
    check("claim", bt.record("claim", ["10", "11"], ts=108, path=path))
    check("wake", bt.record("wake_sent", ["10", "11"], ts=108.5, path=path))
    check("first", bt.record("first_action", ["10", "11"], ts=180, path=path))
    check("reserve", bt.record("reserve", ["10", "11"], ts=190, path=path))
    check("statusdel", bt.record("status_deleted", ["10", "11"], ts=191, path=path))
    check("sent", bt.record("telegram_sent", ["10", "11"], ts=192, path=path))
    r = rows(path)
    check("order", [x["stage"] for x in r] == [
        "enqueue", "enqueue", "claim", "wake_sent", "first_action",
        "reserve", "status_deleted", "telegram_sent"])
    check("claim dt from last enqueue", r[2]["dt"] == 6)
    check("wake dt", r[3]["dt"] == 0.5)
    check("first_action dt = unknown window", r[4]["dt"] == 71.5)
    check("reserve dt from first_action", r[5]["dt"] == 10)
    check("status dt", r[6]["dt"] == 1)
    check("sent dt", r[7]["dt"] == 1)
    check("record shape only", all(
        set(x) == {"ids", "retry", "stage", "ts", "dt"} for x in r))
    raw = open(path).read()
    check("no private text fields", "text" not in raw and "caption" not in raw)

    # 1.9.20 checkpoints inside answer preparation: the 36.017s
    # first_action->reserve window splits into context / tools /
    # composing, each dt from the previous recorded stage.
    bt.record("enqueue", ["40"], ts=1000, path=path)
    bt.record("claim", ["40"], ts=1004, path=path)
    bt.record("wake_sent", ["40"], ts=1006, path=path)
    bt.record("first_action", ["40"], ts=1018, path=path)
    check("context_ready", bt.record("context_ready", ["40"], ts=1028, path=path))
    check("tools_done", bt.record("tools_done", ["40"], ts=1050, path=path))
    check("answer_ready", bt.record("answer_ready", ["40"], ts=1054, path=path))
    bt.record("reserve", ["40"], ts=1054.5, path=path)
    r40 = [x for x in rows(path) if x["ids"] == ["40"]]
    check("checkpoint order", [x["stage"] for x in r40] == [
        "enqueue", "claim", "wake_sent", "first_action", "context_ready",
        "tools_done", "answer_ready", "reserve"])
    check("context dt = context/decision", r40[4]["dt"] == 10)
    check("tools dt = tool work", r40[5]["dt"] == 22)
    check("answer dt = composing", r40[6]["dt"] == 4)
    check("reserve dt = send-call overhead", r40[7]["dt"] == 0.5)
    check("checkpoint sum = first_action->reserve",
          r40[4]["dt"] + r40[5]["dt"] + r40[6]["dt"] + r40[7]["dt"] == 36.5)
    # duplicate + late/out-of-order checkpoints are skipped, first wins
    check("duplicate context_ready skipped",
          not bt.record("context_ready", ["40"], ts=1060, path=path))
    check("duplicate first_action skipped",
          not bt.record("first_action", ["40"], ts=1061, path=path))
    check("checkpoint after reserve skipped",
          not bt.record("answer_ready", ["40"], ts=1062, path=path))
    check("no extra checkpoint rows",
          len([x for x in rows(path) if x["ids"] == ["40"]]) == 8)
    # out-of-order: tools_done first, late context_ready must not rewrite
    bt.record("first_action", ["41"], ts=1100, path=path)
    check("tools before context recorded",
          bt.record("tools_done", ["41"], ts=1110, path=path))
    check("late context_ready skipped",
          not bt.record("context_ready", ["41"], ts=1111, path=path))
    check("answer after out-of-order ok",
          bt.record("answer_ready", ["41"], ts=1113, path=path))
    r41 = [x for x in rows(path) if x["ids"] == ["41"]]
    check("out-of-order timeline clean",
          [x["stage"] for x in r41] ==
          ["first_action", "tools_done", "answer_ready"]
          and r41[1]["dt"] == 10 and r41[2]["dt"] == 3)
    check("invalid checkpoint stage refused",
          not bt.record("tool_name_secret", ["41"], path=path))
    raw = open(path).read()
    check("no tool name/argument fields",
          "tool_name" not in raw and "arguments" not in raw)

    # retry separation
    bt.record("requeue", ["10", "11"], retry=1, ts=200, path=path)
    bt.record("claim", ["10", "11"], retry=1, ts=205, path=path)
    bt.record("held", ["10", "11"], retry=2, ts=300, path=path)
    r = rows(path)
    check("retry1 claim dt", r[-2]["dt"] == 5 and r[-2]["retry"] == 1)
    check("held retry2 dt null", r[-1]["dt"] is None and r[-1]["retry"] == 2)

    # cancelled + worker_failed stages
    check("cancelled", bt.record("cancelled", ["12"], ts=310, path=path))
    check("worker_failed", bt.record("worker_failed", ["13"], ts=311, path=path))
    check("unknown stage refused", not bt.record("bogus", ["13"], path=path))
    check("empty ids refused", not bt.record("claim", [], path=path))

    # corrupt line tolerated, dt still computed
    with open(path, "a") as f:
        f.write("{corrupt\n")
    check("after corrupt", bt.record("enqueue", ["20"], ts=400, path=path))
    check("claim after corrupt",
          bt.record("claim", ["20"], ts=404, path=path))
    check("dt after corrupt", rows(path)[-1]["dt"] == 4)

    # busy lock: record skipped, never blocks, returns False fast
    lockf = open(path + ".lock", "a+")
    fcntl.flock(lockf, fcntl.LOCK_EX)
    check("busy lock skips", not bt.record("enqueue", ["21"], path=path))
    fcntl.flock(lockf, fcntl.LOCK_UN)
    lockf.close()
    check("lock free again", bt.record("enqueue", ["21"], ts=410, path=path))

    # unwritable path: swallowed, False, no raise
    check("bad path swallowed",
          not bt.record("enqueue", ["22"], path="/proc/nope/t.jsonl"))

    # record_file: ids+retry from claimed, text never stored
    claimed = os.path.join(d, "claimed-1-x.jsonl")
    with open(claimed, "w") as f:
        f.write(json.dumps({"message_id": 30, "text": "SECRET-TEXT"}) + "\n")
        f.write(json.dumps({"message_id": 31, "text": "MORE",
                            "_recovery": {"retries": 1}}) + "\n")
    check("record_file", bt.record_file("claim", claimed, ts=500))
    r = rows(os.path.join(d, "telegram-timing.jsonl"))
    check("record_file ids/retry",
          r[-1]["ids"] == ["30", "31"] and r[-1]["retry"] == 1)
    check("record_file no text",
          "SECRET-TEXT" not in open(os.path.join(
              d, "telegram-timing.jsonl")).read())

    # rotation cap
    big = os.path.join(d, "big.jsonl")
    with open(big, "w") as f:
        for i in range(6000):
            f.write(json.dumps({"ids": [str(i)], "retry": 0,
                                "stage": "enqueue", "ts": i,
                                "dt": None}) + "\n" + " " * 400 + "\n")
    bt.record("enqueue", ["9999"], ts=9999, path=big)
    check("rotation keeps cap", len(rows(big)) <= bt.KEEP_LINES + 1)

print(f"{PASS} pass / {FAIL} fail")
sys.exit(1 if FAIL else 0)
