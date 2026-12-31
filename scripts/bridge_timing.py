#!/usr/bin/env python3
"""Stage timing for the Telegram bridge (1.9.12; checkpoints 1.9.20;
per-tool timing 1.9.22).

One JSONL record per stage: {"ids": [...], "retry": n, "stage": str,
"ts": float, "dt": float|null}. dt is seconds since the previous
recorded stage of the same batch+retry (for claim, since the latest
enqueue of its ids). Tool records additionally carry the tool name,
a caller-chosen call id, phase outcome and, on tool_end, the exact
duration of that one call. Only ids/stage/tool/time are stored —
never message text, reply text, tool arguments or secrets.

Timing must never break the bridge: every failure is swallowed, the
lock is non-blocking (a busy lock skips the record), and no network or
wait happens here. The log rotates at ~2MB keeping the last 5000
records.

Wake acceptance / execute start cannot be observed from outside the
runtime, so they are NOT recorded: the worker records first_action
itself (send-telegram.py timing-first-action) as its first execute
action, and the claim->first_action gap is explicitly the unknown
acceptance/start window, never "model time".

Inside answer preparation (1.9.20) the worker records three more
checkpoints with send-telegram.py timing-mark: context_ready (needed
context read / decided), tools_done (last non-send tool finished) and
answer_ready (final text/file/voice ready, just before the send call).
So first_action->context_ready is context/initial decision,
context_ready->tools_done is tool work, tools_done->answer_ready is
composing the answer and answer_ready->reserve is send-call overhead.
Checkpoints are first-wins and order-guarded: a duplicate, or an
earlier checkpoint arriving after a later one, is skipped instead of
polluting the timeline.

Per-tool timing (1.9.22): the worker records tool_start immediately
before every non-send tool/check and tool_end immediately after it,
with the same call id, via send-telegram.py timing-tool. The end
record's duration is that single call's exact seconds, so a slow
window can be split tool by tool instead of one tools_done lump.
Parallel calls use distinct call ids. Tool records never change the
stage dt chain: tools_done still measures the whole tool window.
Only the tool name, call id, outcome and times are stored — never
arguments, results, text or secrets.
"""
import fcntl
import json
import os
import re
import sys
import time

STAGES = ("enqueue", "claim", "wake_sent", "first_action",
          "context_ready", "tool_start", "tool_end", "tools_done",
          "answer_ready", "reserve", "status_deleted",
          "telegram_sent", "worker_failed", "requeue", "held",
          "cancelled")
TOOL_STAGES = ("tool_start", "tool_end")
TOOL_OUTCOMES = ("ok", "error", "unknown")
_TOOL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$")
_CALL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$")
# Worker checkpoints inside answer preparation, in order (1.9.20).
# first_action is included so a duplicate/late checkpoint sequence
# cannot rewrite the start of the window either.
CHECKPOINT_STAGES = ("first_action", "context_ready", "tools_done",
                     "answer_ready")
# Stages the timing-mark subcommand may record (first_action has its
# own timing-first-action subcommand).
MARK_STAGES = ("context_ready", "tools_done", "answer_ready")
MAX_BYTES = 2_000_000
KEEP_LINES = 5000


def timing_path(state_dir=None):
    env = os.environ.get("TIMING_PATH")
    if env:
        return env
    # Canonical state dir (1.9.19, P2-6): one directory for queue,
    # claimed batches, outbox.lock and timing, whichever env a given
    # process was started with. BRIDGE_STATE_DIR wins, then the queue
    # directory (claimed batches live beside the queue), then the
    # caller's state_dir.
    canonical = os.environ.get("BRIDGE_STATE_DIR") or ""
    if canonical:
        return os.path.join(canonical, "telegram-timing.jsonl")
    if state_dir:
        return os.path.join(state_dir, "telegram-timing.jsonl")
    q = os.environ.get("QUEUE_PATH") or ""
    if q:
        return os.path.join(os.path.dirname(os.path.abspath(q)),
                            "telegram-timing.jsonl")
    return "./telegram-timing.jsonl"


def _loads(line):
    try:
        rec = json.loads(line)
    except Exception:
        return {}
    return rec if isinstance(rec, dict) else {}


def _prev_ts(path, ids, retry, stage=None):
    """Latest ts of a previous stage for this batch+retry. Enqueue
    records are per-item, so an enqueue whose single id is in the
    batch counts (claim dt then measures from the last enqueue)."""
    idset = {str(i) for i in ids}
    best = None
    try:
        with open(path) as f:
            for line in f:
                if not line.strip():
                    continue
                rec = _loads(line)
                if rec.get("retry") != retry:
                    continue
                rids = rec.get("ids")
                if not isinstance(rids, list) or not rids:
                    continue
                rids = {str(i) for i in rids}
                if rec.get("stage") in TOOL_STAGES:
                    continue  # per-tool rows never split stage dt
                if rids == idset or (stage == "claim"
                                     and rec.get("stage") == "enqueue"
                                     and rids <= idset):
                    ts = rec.get("ts")
                    if isinstance(ts, (int, float)):
                        best = ts if best is None else max(best, ts)
    except Exception:
        pass
    return best


def _existing_stages(path, ids, retry):
    """Stage names already recorded for this exact batch+retry."""
    idset = {str(i) for i in ids}
    found = set()
    try:
        with open(path) as f:
            for line in f:
                if not line.strip():
                    continue
                rec = _loads(line)
                if rec.get("retry") != retry:
                    continue
                rids = rec.get("ids")
                if not isinstance(rids, list):
                    continue
                if {str(i) for i in rids} == idset:
                    stage = rec.get("stage")
                    if isinstance(stage, str):
                        found.add(stage)
    except Exception:
        pass
    return found


def _rotate(path):
    try:
        if os.path.getsize(path) <= MAX_BYTES:
            return
        with open(path) as f:
            lines = f.readlines()
        tmp = path + f".tmp-{os.getpid()}"
        with open(tmp, "w") as f:
            f.writelines(lines[-KEEP_LINES:])
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except Exception:
        pass


def record(stage, ids, retry=0, ts=None, state_dir=None, path=None):
    """Append one stage record. Returns True if written. Never raises."""
    try:
        if stage not in STAGES:
            return False
        ids = [str(i) for i in (ids or []) if i is not None and str(i) != ""]
        if not ids:
            return False
        retry = int(retry or 0)
        ts = time.time() if ts is None else float(ts)
        path = path or timing_path(state_dir)
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
        with open(path + ".lock", "a+") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                return False  # busy: skip, never block the bridge
            if stage in CHECKPOINT_STAGES:
                # First-wins + order guard (1.9.20): a duplicate
                # checkpoint, or an earlier one arriving after a
                # later checkpoint (or after reserve, i.e. the send
                # already started), is skipped. Timing stays
                # fail-open: skipping never blocks the reply.
                existing = _existing_stages(path, ids, retry)
                idx = CHECKPOINT_STAGES.index(stage)
                if any(st in existing
                       for st in CHECKPOINT_STAGES[idx:]) \
                        or "reserve" in existing:
                    return False
            prev = _prev_ts(path, ids, retry, stage)
            dt = round(ts - prev, 3) if prev is not None else None
            if dt is not None and dt < 0:
                dt = 0.0  # clock step: never record a negative gap
            with open(path, "a") as f:
                f.write(json.dumps({"ids": ids, "retry": retry,
                                    "stage": stage, "ts": round(ts, 3),
                                    "dt": dt}) + "\n")
                f.flush()
                os.fsync(f.fileno())
            _rotate(path)
        return True
    except Exception:
        return False


def record_tool(phase, tool, call, ids, retry=0, outcome=None,
                ts=None, state_dir=None, path=None):
    """Record one tool_start/tool_end row (1.9.22).

    Returns {"recorded": bool, "duration": float|None}. A duplicate
    start, a duplicate end, an end without its start, or an end whose
    tool differs from the start is skipped. Never raises; a busy lock
    skips the row instead of blocking the bridge.
    """
    out = {"recorded": False, "duration": None}
    try:
        if phase not in ("start", "end"):
            return out
        tool = str(tool or "")
        call = str(call or "")
        if not _TOOL_RE.match(tool) or not _CALL_RE.match(call):
            return out
        if phase == "end":
            outcome = outcome if outcome in TOOL_OUTCOMES else "unknown"
        ids = [str(i) for i in (ids or [])
               if i is not None and str(i) != ""]
        if not ids:
            return out
        retry = int(retry or 0)
        ts = time.time() if ts is None else float(ts)
        path = path or timing_path(state_dir)
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
        with open(path + ".lock", "a+") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                return out
            start_ts = None
            start_tool = None
            seen_end = False
            try:
                with open(path) as f:
                    for line in f:
                        rec = _loads(line)
                        if rec.get("retry") != retry:
                            continue
                        rids = rec.get("ids")
                        if not isinstance(rids, list) or \
                                {str(i) for i in rids} != set(ids):
                            continue
                        if rec.get("call") != call:
                            continue
                        if rec.get("stage") == "tool_start":
                            start_ts = rec.get("ts")
                            start_tool = rec.get("tool")
                        elif rec.get("stage") == "tool_end":
                            seen_end = True
            except Exception:
                pass
            if phase == "start" and start_ts is not None:
                return out
            if phase == "end" and (start_ts is None or seen_end
                                   or start_tool != tool):
                return out
            duration = None
            if phase == "end":
                duration = round(max(0.0, ts - float(start_ts)), 3)
            row = {"ids": ids, "retry": retry,
                   "stage": "tool_" + phase, "tool": tool,
                   "call": call, "ts": round(ts, 3),
                   "dt": duration, "duration": duration}
            if phase == "end":
                row["outcome"] = outcome
            with open(path, "a") as f:
                f.write(json.dumps(row) + "\n")
                f.flush()
                os.fsync(f.fileno())
            _rotate(path)
            out = {"recorded": True, "duration": duration}
        return out
    except Exception:
        return out


def _item_key(item):
    if not isinstance(item, dict):
        return None
    key = item.get("reply_for")
    if key is not None and str(key) != "":
        return str(key)
    mid = item.get("message_id")
    return str(mid) if mid is not None else None


def record_file(stage, claimed_path, ts=None):
    """Record a stage for the batch in a claimed-*.jsonl file: ids and
    retry come from the items (_recovery stamp), text is never read
    into the timing log."""
    try:
        ids = []
        retry = 0
        with open(claimed_path) as f:
            for line in f:
                if not line.strip():
                    continue
                item = _loads(line)
                key = _item_key(item)
                if key is not None:
                    ids.append(key)
                rec = item.get("_recovery")
                if isinstance(rec, dict):
                    retry = max(retry, int(rec.get("retries") or 0))
        state_dir = os.path.dirname(os.path.abspath(claimed_path))
        return record(stage, ids, retry=retry, ts=ts, state_dir=state_dir)
    except Exception:
        return False


def main(argv):
    # CLI for the hook: bridge_timing.py record-file <stage> <claimed>
    # Always exit 0: timing failure must never fail the hook.
    try:
        if len(argv) == 4 and argv[1] == "record-file":
            record_file(argv[2], argv[3])
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
