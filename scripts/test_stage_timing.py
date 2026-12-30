#!/usr/bin/env python3
"""Dry tests for 1.9.12 stage timing. No Telegram, no network."""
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
