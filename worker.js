// Muse Telegram bridge on Cloudflare — the sleep path only:
// Telegram webhook -> D1 queue -> wake email to Muse Mail.
//
// While Muse is awake the webhook is OFF and Muse reads Telegram
// directly (scripts/listener.py), sending POST /heartbeat every ~20s.
// The cron watchdog below re-arms the webhook once the heartbeat has
// been stale for SLEEP_AFTER seconds; the next message then queues
// here and the wake email fires. A recent heartbeat (meta.last_poll)
// also suppresses the wake email: Muse is already up.
// Secrets (set by owner in CF dashboard, never in code):
//   BOT_TOKEN, GMAIL_APP_PASSWORD, WEBHOOK_SECRET, QUEUE_SECRET
// Vars: ALLOWED_USER_ID, WAKE_EMAIL, FROM_EMAIL, WORKER_URL
import { connect } from "cloudflare:sockets";
const MAX_FILE = 20 * 1024 * 1024;
// Grace periods: a momentary listener/heartbeat gap must NOT flip to
// Cloudflare + wake email mid-conversation, but a long grace makes the
// owner wait minutes for even the status message when the environment
// has just slept. The listener heartbeats every ~20s and the hook
// restarts a dead listener within seconds, so 60s of silence (3 missed
// heartbeats) already means real sleep; the per-minute cron then arms
// the webhook and Telegram delivers the held update + status.
// AWAKE_WINDOW must stay below SLEEP_AFTER, otherwise a webhook message
// arriving right after arming would suppress its own wake email.
const LEASE_TTL = 35; // heartbeat lease: 10s beats, 2 missed + 5s margin
const AWAKE_WINDOW = LEASE_TTL; // aligned: wake email suppressed only inside lease
const SLEEP_AFTER = LEASE_TTL; // aligned: alarm arms webhook at lease expiry

// Schema bootstrap is memoized per isolate: it used to run the CREATE TABLE
// IF NOT EXISTS statements and the ALTER migration on every request and
// every cron tick. If an attempt fails, the cached promise is cleared so a
// transient D1 error does not permanently wedge the isolate. (Long-term,
// this DDL belongs in a D1 migration / schema.sql step at deploy time.)
let schemaPromise = null;
function ensureSchema(env) {
  if (!schemaPromise) {
    schemaPromise = (async () => {
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS queue(
           id INTEGER PRIMARY KEY AUTOINCREMENT,
           update_id INTEGER UNIQUE,
           chat_id INTEGER, user_id INTEGER, username TEXT,
           text TEXT, attachment TEXT, file_id TEXT, file_name TEXT,
           file_size INTEGER, ts INTEGER, done INTEGER DEFAULT 0)`
      ).run();
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)`).run();
      // Versioned-in-code migration (1.9.24): every queue column the
      // code reads/writes is added if missing, so an old-schema DB
      // upgrades in place instead of failing INSERTs.
      for (const col of ["update_id INTEGER", "chat_id INTEGER",
          "user_id INTEGER", "username TEXT", "text TEXT",
          "attachment TEXT", "file_id TEXT", "file_name TEXT",
          "file_size INTEGER", "ts INTEGER", "done INTEGER DEFAULT 0",
          "status_message_id INTEGER", "acked_at INTEGER",
          "message_id INTEGER", "context TEXT", "reply_for TEXT",
          "callback_data TEXT", "claimed_until INTEGER DEFAULT 0"]) {
        try {
          await env.DB.prepare(`ALTER TABLE queue ADD COLUMN ${col}`).run();
        } catch (e) {
          if (!/duplicate column/i.test(String(e && e.message || e))) throw e;
        }
      }
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS local_commands(update_id INTEGER PRIMARY KEY, ts INTEGER)`).run();
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS ack_reactions(update_id INTEGER PRIMARY KEY, chat_id INTEGER, message_id INTEGER, emoji TEXT, ts INTEGER)`).run();
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS pending_reactions(reply_for TEXT PRIMARY KEY, payload TEXT, ts INTEGER)`).run();
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS delete_pending(chat_id INTEGER, message_id INTEGER, attempts INTEGER DEFAULT 0, next_retry INTEGER DEFAULT 0, created_ts INTEGER, PRIMARY KEY(chat_id, message_id))`).run();
    })().catch((e) => {
      schemaPromise = null;
      throw e;
    });
  }
  return schemaPromise;
}

// Constant-time comparison for shared secrets. Missing, non-string or empty
// values always compare false, so an unset env secret can never match a
// header such as "Bearer undefined" or a missing one (null).
// `crypto.subtle.timingSafeEqual` is a Workers-only extension of Web Crypto.
async function timingSafeEqualStr(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || !a.length || !b.length)
    return false;
  const enc = new TextEncoder();
  const ab = enc.encode(a), bb = enc.encode(b);
  if (ab.byteLength !== bb.byteLength) return false;
  return crypto.subtle.timingSafeEqual(ab, bb);
}

// Authorization: Bearer <QUEUE_SECRET>. env.QUEUE_SECRET must be a non-empty
// string before any comparison happens.
async function hasValidQueueSecret(req, env) {
  const secret = env.QUEUE_SECRET;
  if (typeof secret !== "string" || !secret.length) return false;
  return timingSafeEqualStr(req.headers.get("Authorization"), "Bearer " + secret);
}

// X-Telegram-Bot-Api-Secret-Token: <WEBHOOK_SECRET>. env.WEBHOOK_SECRET must
// be a non-empty string before any comparison happens.
async function hasValidWebhookSecret(req, env) {
  const secret = env.WEBHOOK_SECRET;
  if (typeof secret !== "string" || !secret.length) return false;
  return timingSafeEqualStr(
    req.headers.get("X-Telegram-Bot-Api-Secret-Token"), secret);
}

// Redacted error label: never echo upstream text (SMTP replies can echo
// the base64 AUTH line; Telegram descriptions can carry ids). Only a
// stage word + numeric code survive.
function safeErr(e, stage = "error") {
  const m = String(e && e.message || e || "");
  const code = (m.match(/\b(\d{3})\b/) || [])[1];
  return code ? `${stage}:${code}` : stage;
}
async function tg(env, method, params) {
  try {
    const r = await fetch(`https://api.telegram.org/bot${env.BOT_TOKEN}/${method}`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify(params),
      signal: AbortSignal.timeout(10000),
    });
    const out = await r.json().catch(() => ({ ok: false }));
    if (!r.ok && out.ok !== false) return { ok: false, description: `http ${r.status}` };
    if (out && out.description) out.description = String(out.description).slice(0, 120);
    return out;
  } catch (e) { return { ok: false, description: safeErr(e, "tg") }; }
}

async function smtpSend(env, subject, bodyText) {
  const socket = connect(
    { hostname: "smtp.gmail.com", port: 465 },
    { secureTransport: "on", allowHalfOpen: false });
  const writer = socket.writable.getWriter();
  const reader = socket.readable.getReader();
  const enc = new TextEncoder(), dec = new TextDecoder();
  let buf = "";
  async function readReply() {
    while (!/\r\n$/.test(buf) || !/^\d{3} /m.test(buf.split("\r\n").filter(Boolean).pop() || "")) {
      const { value, done } = await Promise.race([
        reader.read(),
        new Promise((_, reject) =>
          setTimeout(() => reject(new Error("smtp timeout")), 15000)),
      ]);
      if (done) break;
      buf += dec.decode(value, { stream: true });
      const lines = buf.split("\r\n").filter(Boolean);
      if (lines.length && /^\d{3} /.test(lines[lines.length - 1])) break;
    }
    const out = buf; buf = "";
    return out;
  }
  async function cmd(line, expect) {
    await writer.write(enc.encode(line + "\r\n"));
    const r = await readReply();
    if (expect && !r.startsWith(expect)) throw new Error("smtp " + (r.match(/^\d{3}/) || ["err"])[0]);
    return r;
  }
  try {
    const greet = await readReply();
    if (!greet.startsWith("220")) throw new Error("smtp " + (greet.match(/^\d{3}/) || ["greet"])[0]);
    await cmd("EHLO muse-telegram-bridge", "250");
    await cmd("AUTH LOGIN", "334");
    await cmd(btoa(env.FROM_EMAIL), "334");
    await cmd(btoa(env.GMAIL_APP_PASSWORD), "235");
    await cmd(`MAIL FROM:<${env.FROM_EMAIL}>`, "250");
    await cmd(`RCPT TO:<${env.WAKE_EMAIL}>`, "250");
    await cmd("DATA", "354");
    const msg =
      `From: Muse Telegram Bridge <${env.FROM_EMAIL}>\r\n` +
      `To: <${env.WAKE_EMAIL}>\r\n` +
      `Subject: =?UTF-8?B?${btoa(String.fromCharCode(...new TextEncoder().encode(subject)))}?=\r\n` +
      "MIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n" +
      bodyText.replace(/\n/g, "\r\n") + "\r\n.\r\n";
    await writer.write(enc.encode(msg));
    const r = await readReply();
    if (!r.startsWith("250")) throw new Error("smtp " + (r.match(/^\d{3}/) || ["data"])[0]);
    await cmd("QUIT", "221").catch(() => {});
    return "sent";
  } finally {
    try { await socket.close(); } catch (e) {}
  }
}

// In-flight guard (per isolate): a second message that lands while SMTP is
// still running returns "debounced" instead of sending a duplicate email.
// Cleared in finally, so a failed send leaves no 30s lockout behind and the
// next message retries immediately.
let wakeInFlight = false;

// Claimed-work wake state (independent-review P0/P1, verified 2026-12-28): the count
// alone had no timestamp, no TTL and only a 30s debounce, so a stale
// unanswered_claimed woke the model every cron tick forever (61 emails
// in 61 ticks reproduced with mocks). Now: heartbeat stamps
// unanswered_claimed_at, claimed wake expires CLAIMED_TTL after the
// last report, and cron wake retries back off 1,2,4,8,15 min with a
// rolling cap of 6 wake emails/hour. Reset on zero work / cancel.
const BRIDGE_VERSION = "1.9.27";  // bump with VERSION on every release
const CLAIMED_TTL = 6 * 3600;
const WAKE_BACKOFF = [60, 120, 240, 480, 900];
const WAKE_MAX_PER_HOUR = 6;
async function getMeta(env, k) {
  try {
    const r = await env.DB.prepare(`SELECT v FROM meta WHERE k='${k}'`).first();
    return r ? r.v : null;
  } catch (e) { return null; }
}
async function setMeta(env, k, v) {
  await env.DB.prepare(
    "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
  ).bind(k, String(v)).run();
}
async function deleteMeta(env, keys) {
  if (keys.length) await env.DB.batch(keys.map((k) =>
    env.DB.prepare("DELETE FROM meta WHERE k=?").bind(k)));
}
async function readWakeState(env) {
  const raw = await getMeta(env, "wake_backoff_state");
  if (!raw) return null;
  try {
    const s = JSON.parse(raw);
    return {
      attempts: Number(s.attempts) || 0,
      last_at: Number(s.last_at) || 0,
      next_at: Number(s.next_at) || 0,
      reason: s.reason || null,
      window: Array.isArray(s.window) ? s.window.map(Number).filter(Boolean) : [],
    };
  } catch (e) { return null; }
}
async function writeWakeState(env, s) {
  await setMeta(env, "wake_backoff_state", JSON.stringify(s));
}
async function resetWakeBackoff(env) {
  if (await getMeta(env, "wake_backoff_state") !== null)
    await deleteMeta(env, ["wake_backoff_state"]);
}

async function claimWakeSlot(env, now, force) {
  // Atomic last_wake claim BEFORE SMTP: concurrent isolates cannot both
  // pass a read-then-send dedupe. 30s floor; backoff/cap checked by caller
  // from wake state, and a failed SMTP still consumes the slot + attempt.
  const upd = await env.DB.prepare(
    "UPDATE meta SET v=? WHERE k='last_wake' AND CAST(v AS INTEGER) <= ?"
  ).bind(String(now), now - 30).run();
  if (upd.meta && upd.meta.changes) return true;
  const ins = await env.DB.prepare(
    "INSERT OR IGNORE INTO meta(k,v) VALUES('last_wake',?)").bind(String(now)).run();
  if (ins.meta && ins.meta.changes) return true;
  if (force) { await setMeta(env, "last_wake", now); return true; }
  return false;
}
async function recordWakeAttempt(env, reason, at) {
  const s = (await readWakeState(env)) ||
    { attempts: 0, last_at: 0, next_at: 0, reason, window: [] };
  s.attempts = (Number(s.attempts) || 0) + 1;
  s.last_at = at; s.reason = reason;
  s.window = (s.window || []).filter((x) => x > at - 3600);
  s.window.push(at);
  const gap = WAKE_BACKOFF[Math.min(s.attempts - 1, WAKE_BACKOFF.length - 1)];
  s.next_at = at + gap;
  if (s.window.length >= WAKE_MAX_PER_HOUR)
    s.next_at = Math.max(s.next_at, s.window[0] + 3600);
  await writeWakeState(env, s);
  return s;
}
async function wakeEmail(env, opts = {}) {
  if (typeof opts === "boolean") opts = { force: opts };
  const force = !!opts.force;
  if (!env.GMAIL_APP_PASSWORD) return "no-gmail-password";
  const now = Math.floor(Date.now() / 1000);
  if (!force) {
    const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
    if (poll && now - Number(poll.v) < AWAKE_WINDOW) return "awake-no-email";
  }
  if (wakeInFlight) return "debounced";
  wakeInFlight = true;
  try {
    if (!force) {
      const st = await readWakeState(env);
      const win = st ? st.window.filter((x) => x > now - 3600) : [];
      if (st && now < st.next_at) return `backoff-until:${st.next_at}`;
      if (win.length >= WAKE_MAX_PER_HOUR) return `backoff-until:${win[0] + 3600}`;
    }
    if (!(await claimWakeSlot(env, now, force))) return "debounced";
    // Distinguish cloud pending from claimed-but-unanswered work: with
    // pending=0 the old generic "take the cloud queue" email let the
    // woken agent conclude there was nothing to do (reproduced).
    const pending = Number.isInteger(opts.pending) ? opts.pending : null;
    const claimed = Number.isInteger(opts.unansweredClaimed) ? opts.unansweredClaimed : 0;
    const reason = opts.reason ||
      (pending > 0 && claimed > 0 ? "pending+claimed" : claimed > 0 ? "claimed" : "pending");
    let subject, lines;
    if (reason === "claimed") {
      subject = `Telegram bridge event: claimed=${claimed} pending=${pending === null ? 0 : pending}`;
      lines = [
        "event: telegram_message",
        `unanswered_claimed: ${claimed}`,
        `pending_cloud: ${pending === null ? 0 : pending}`,
        "claimed_batch_state: claimed",
        "final_reply_recorded: false",
        "state_files: state/claimed-*.jsonl, state/replied.jsonl, lease sidecars",
        "reply_channel: telegram",
        "final_reply_count: 1",
      ];
    } else if (reason === "pending+claimed") {
      subject = `Telegram bridge event: pending=${pending} claimed=${claimed}`;
      lines = [
        "event: telegram_message",
        `pending_cloud: ${pending}`,
        `unanswered_claimed: ${claimed}`,
        "claimed_batch_state: claimed",
        "final_reply_recorded: false",
        "state_files: state/claimed-*.jsonl, state/replied.jsonl, lease sidecars",
        "reply_channel: telegram",
        "final_reply_count: 1",
      ];
    } else {
      subject = `Telegram bridge event: pending=${pending === null ? "unknown" : pending} claimed=${claimed}`;
      lines = [
        "event: telegram_message",
        `pending_cloud: ${pending === null ? "unknown" : pending}`,
        `unanswered_claimed: ${claimed}`,
        "reply_channel: telegram",
        "final_reply_count: 1",
      ];
    }
    // Stage identifiers are carried by the local hook payload, which
    // has the real ids; this email carries event counts only.
    lines.unshift("timing_ids_in_this_email: none", "stage_data_source: local_hook_payload");
    let out;
    try {
      out = await smtpSend(env, subject, lines.join("\n"));
    } catch (e) {
      // SMTP failure counts as an attempt in the window with escalating
      // backoff (a broken SMTP must not retry every cron tick / message).
      try { if (!force) await recordWakeAttempt(env, reason, now); } catch (e2) {}
      throw e;
    }
    try {
      if (!force) await recordWakeAttempt(env, reason, Math.floor(Date.now() / 1000));
    } catch (e) { /* best-effort; email already sent, slot already claimed */ }
    return out;
  } catch (e) {
    return "smtp-error:" + safeErr(e, "smtp");
  } finally {
    wakeInFlight = false;
  }
}

// Typing keeper: a single sendChatAction expires after ~5s, and in sleep
// mode nobody refreshed it until Muse woke and the local refresher
// started — so the owner saw no typing for the whole wake gap. The webhook
// handler keeps pulsing via waitUntil, and the per-minute cron continues
// the pulses while the queue item is unacked (capped at 15 min from the
// message, so a lost ack cannot type forever). Stops as soon as the item
// is acked, which happens right after the reply is sent.
const sleepMs = (ms) => new Promise((r) => setTimeout(r, ms));
async function typingLoop(env, chatId, updateId, seconds) {
  const deadline = Date.now() + seconds * 1000;
  let pulse = 0;
  while (Date.now() < deadline) {
    try {
      await tg(env, "sendChatAction", { chat_id: chatId, action: "typing" });
    } catch (e) {}
    await sleepMs(4000);
    pulse += 1;
    if (pulse % 2 === 0) { // ack check every ~8s, keeps D1/CPU low
      try {
        const row = await env.DB.prepare(
          "SELECT done FROM queue WHERE update_id=?").bind(updateId).first();
        if (!row || row.done) return;
      } catch (e) {}
    }
  }
}

// Acked queue rows are deleted after 30 days (
// unacked rows are NEVER deleted). Guarded by meta 'last_cleanup' so the
// DELETE runs at most once an hour; every other cron tick only pays one
// indexed meta read. Best-effort: a failure is retried next hour.
const CLEANUP_EVERY = 3600;         // seconds between cleanup runs
const CLEANUP_AFTER = 30 * 86400;   // keep acked rows for 30 days
async function cleanupOldQueue(env) {
  const now = Math.floor(Date.now() / 1000);
  const row = await env.DB.prepare(
    "SELECT v FROM meta WHERE k='last_cleanup'").first();
  if (row && now - Number(row.v) < CLEANUP_EVERY) return;
  try {
    await env.DB.prepare(
      "DELETE FROM queue WHERE done=1 AND ((acked_at IS NOT NULL AND acked_at < ?) OR (acked_at IS NULL AND ts < ?))"
    ).bind(now - CLEANUP_AFTER, now - CLEANUP_AFTER).run();
    // Unacked rows older than 30d: scrub payload, keep tombstone row
    // so dedupe still works without retaining message text forever.
    await env.DB.prepare(
      "UPDATE queue SET text=NULL, context=NULL, file_id=NULL, file_name=NULL WHERE done=0 AND ts < ? AND text IS NOT NULL"
    ).bind(now - CLEANUP_AFTER).run();
    await env.DB.prepare(
      "DELETE FROM meta WHERE k='cancel_requested_at' AND CAST(v AS INTEGER) < ?"
    ).bind(now - CLEANUP_AFTER).run();
    // Tombstone/cancel generation expire after 30d (message ids are
    // monotonic; a month-old tombstone only risks suppressing nothing).
    const tombAt = Number(await getMeta(env, "cancel_before_at")) || 0;
    if (tombAt && tombAt < now - CLEANUP_AFTER)
      await deleteMeta(env, ["cancel_before_message_id", "cancel_before_at",
                             "cancel_requested", "cancel_requested_at"]);
    await env.DB.prepare("DELETE FROM ack_reactions WHERE ts < ?")
      .bind(now - CLEANUP_AFTER).run();
    await env.DB.prepare("DELETE FROM local_commands WHERE ts < ?")
      .bind(now - 7 * 86400).run();
    await env.DB.prepare(
      "INSERT INTO meta(k,v) VALUES('last_cleanup',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
    ).bind(String(now)).run();
  } catch (e) { /* stamp only after success: retried next tick */ }
}


const BUTTONS = { keyboard: [[{text:"🏓 پینگ"},{text:"📊 وضعیت"}],[{text:"🪙 مصرف توکن ها"},{text:"🛑 لغو"}]], resize_keyboard: true, is_persistent: true };
const STATUS_CANCEL = { inline_keyboard: [[{ text: "🛑 لغو", callback_data: "__cancel__" }]] }; // glass cancel under status (1.9.2); inline only, never reply keyboard
const BUTTON_CMDS = {"🏓 پینگ":"/ping","📊 وضعیت":"/status","🪙 مصرف توکن ها":"/tokens","🪙 توکن‌ها":"/tokens","🛑 لغو":"/cancel"};

function isForwarded(msg) {
  return !!(msg && (msg.forward_origin || msg.forward_from ||
    msg.forward_from_chat || msg.forward_sender_name || msg.forward_date ||
    msg.forward_signature));
}
function ctxPerson(p) {
  if (!p || typeof p !== "object") return null;
  const name = [p.first_name, p.last_name].filter(Boolean).join(" ");
  const out = { id: p.id, name: name || p.title || null,
    username: p.username || null, is_bot: !!p.is_bot };
  for (const k of Object.keys(out)) if (!out[k]) delete out[k];
  return Object.keys(out).length ? out : null;
}
function ctxMessage(m) {
  if (!m || typeof m !== "object") return null;
  const att = ["document","photo","video","audio","voice","animation",
    "video_note","sticker"].find((f) => m[f]);
  const out = { message_id: m.message_id, date: m.date,
    from: ctxPerson(m.from),
    text: String(m.text || m.caption || "").slice(0, 1000) || null,
    attachment: att || null };
  for (const k of Object.keys(out)) if (!out[k]) delete out[k];
  return Object.keys(out).length ? out : null;
}
function messageContext(msg) {
  if (!msg || typeof msg !== "object") return null;
  const ctx = {};
  const reply = ctxMessage(msg.reply_to_message);
  if (reply) ctx.reply_to = reply;
  if (msg.quote && msg.quote.text)
    ctx.quote = { text: String(msg.quote.text).slice(0, 1000),
                  position: msg.quote.position };
  if (msg.external_reply && typeof msg.external_reply === "object") {
    const e = msg.external_reply;
    ctx.external_reply = { origin: e.origin, chat: ctxPerson(e.chat),
      message_id: e.message_id,
      text: String(e.text || e.caption || "").slice(0, 1000) || null };
  }
  const o = msg.forward_origin;
  if (o && typeof o === "object") {
    ctx.forward = { type: o.type, date: o.date,
      sender: ctxPerson(o.sender_user), sender_name: o.sender_user_name,
      chat: ctxPerson(o.chat), message_id: o.message_id,
      signature: o.author_signature };
  } else if (isForwarded(msg)) {
    ctx.forward = { date: msg.forward_date, sender: ctxPerson(msg.forward_from),
      sender_name: msg.forward_sender_name,
      chat: ctxPerson(msg.forward_from_chat),
      message_id: msg.forward_from_message_id,
      signature: msg.forward_signature };
  }
  if (ctx.forward)
    for (const k of Object.keys(ctx.forward)) if (!ctx.forward[k]) delete ctx.forward[k];
  return Object.keys(ctx).length ? ctx : null;
}
function buttonLabel(message, data) {
  const rows = message && message.reply_markup &&
    message.reply_markup.inline_keyboard;
  for (const row of rows || [])
    for (const b of row || [])
      if (b && b.callback_data === data) return b.text || null;
  return null;
}
function localCommand(msg, env) {
  if (isForwarded(msg)) return null; // forwarded /status is content (1.7.0)
  const raw = String(msg.text || "").trim();
  if (BUTTON_CMDS[raw]) return BUTTON_CMDS[raw];
  const m = raw.match(/^\/(ping|status|cancel|tokens)(?:@([A-Za-z0-9_]+))?(?:\s|$)/);
  if (!m) return null;
  if (m[2] && env && env.BOT_USERNAME &&
      m[2].toLowerCase() !== String(env.BOT_USERNAME).replace(/^@/, "").toLowerCase())
    return null; // addressed to another bot
  return "/" + m[1];
}
function isPrivateOwner(msg, env) {
  return !!(msg && msg.chat && msg.from &&
    String(msg.from.id) === String(env.ALLOWED_USER_ID) &&
    String(msg.chat.id) === String(msg.from.id) &&
    (!msg.chat.type || msg.chat.type === "private"));
}
// Local commands are handled by the bridge itself in BOTH modes. They must
// never enter the D1/local queue, show typing/status, or send a wake email:
// pressing ping/status/tokens/cancel is a bridge health check, not a model turn.
async function cancelGeneration(env) {
  // cancel_requested stores the tombstone message_id (generation), not a
  // timestamp: claimed work newer than the generation is NOT cancelled.
  try {
    const r = await env.DB.prepare("SELECT v FROM meta WHERE k='cancel_requested'").first();
    return r ? Number(r.v) || 0 : 0;
  } catch (e) { return 0; }
}
async function cancelRequested(env) { return (await cancelGeneration(env)) > 0; }
async function effectiveClaimed(env, now) {
  let claimed = Number(await getMeta(env, "unanswered_claimed")) || 0;
  let claimedAt = Number(await getMeta(env, "unanswered_claimed_at")) || 0;
  const maxId = Number(await getMeta(env, "unanswered_claimed_max_id")) || 0;
  const gen = await cancelGeneration(env);
  if (claimed > 0 && claimedAt && now - claimedAt > CLAIMED_TTL) claimed = 0;
  if (claimed > 0 && gen > 0 && maxId > 0 && maxId <= gen) claimed = 0;
  return { claimed, claimedAt, maxId, gen };
}

async function cancelBeforeMessageId(env) {
  try {
    const r = await env.DB.prepare("SELECT v FROM meta WHERE k='cancel_before_message_id'").first();
    return r ? Number(r.v) || 0 : 0;
  } catch (e) { return 0; }
}
async function setCancelBeforeMessageId(env, value) {
  const v = Math.max(0, Math.floor(Number(value) || 0));
  if (v > 0) {
    // Monotonic CAS in SQL: concurrent writers can never lower it.
    await env.DB.prepare(
      "INSERT INTO meta(k,v) VALUES('cancel_before_message_id',?) " +
      "ON CONFLICT(k) DO UPDATE SET v=CAST(MAX(CAST(meta.v AS INTEGER), CAST(excluded.v AS INTEGER)) AS TEXT)"
    ).bind(String(v)).run();
    await setMeta(env, "cancel_before_at", Math.floor(Date.now() / 1000));
  }
  return cancelBeforeMessageId(env);
}
async function rememberWorkerOrigin(env, origin) {
  if (!origin || env.WORKER_URL) return;
  try {
    if ((await getMeta(env, "worker_origin")) !== origin)
      await setMeta(env, "worker_origin", origin);
  } catch (e) {}
}
async function storedWorkerOrigin(env) {
  if (env.WORKER_URL) return env.WORKER_URL.replace(/\/+$/, "");
  try { return (await getMeta(env, "worker_origin")) || ""; }
  catch (e) { return ""; }
}
const DELETE_BACKOFF_W = [5, 15, 60, 300];
function deleteNotFoundW(out) {
  const desc = String((out && out.description) || "").trim().toLowerCase();
  return out && out.error_code === 400 &&
    desc.endsWith("message to delete not found");
}
function deletePermanentW(out) {
  const desc = String((out && out.description) || "").trim().toLowerCase();
  const code = out && out.error_code;
  return (code === 400 && (desc.endsWith("message can't be deleted") ||
    desc.endsWith("chat not found") ||
    desc.endsWith("message_id_invalid"))) ||
    (code === 403 && (desc.includes("bot was blocked") ||
     desc.includes("bot can't initiate") ||
     desc.includes("user is deactivated")));
}
async function deleteStatusTracked(env, chatId, messageId) {
  // Durable delete (1.9.24): failure is recorded in D1 delete_pending
  // and retried by watchdogTick; only ok/exact-not-found/permanent/
  // cap/TTL clears it. Never silently swallow + drop the pointer.
  let out;
  try { out = await tg(env, "deleteMessage", { chat_id: chatId, message_id: messageId }); }
  catch (e) { out = { ok: false, description: String(e && e.message || e) }; }
  const now = Math.floor(Date.now() / 1000);
  if (out && (out.ok || deleteNotFoundW(out))) {
    await env.DB.prepare("DELETE FROM delete_pending WHERE chat_id=? AND message_id=?")
      .bind(chatId, messageId).run().catch(() => {});
    return true;
  }
  const row = await env.DB.prepare(
    "SELECT attempts, created_ts FROM delete_pending WHERE chat_id=? AND message_id=?")
    .bind(chatId, messageId).first().catch(() => null);
  const attempts = (row ? Number(row.attempts) || 0 : 0) + 1;
  const created = row && row.created_ts ? Number(row.created_ts) : now;
  if (deletePermanentW(out) || attempts >= 10 || now - created >= 86400) {
    await env.DB.prepare("DELETE FROM delete_pending WHERE chat_id=? AND message_id=?")
      .bind(chatId, messageId).run().catch(() => {});
    return false;
  }
  let ra = out && out.parameters && Number(out.parameters.retry_after);
  if (!Number.isFinite(ra) || ra < 0) ra = 0;
  ra = Math.min(ra, 3600);
  const wait = Math.max(DELETE_BACKOFF_W[Math.min(attempts - 1, 3)], ra);
  try {
    await env.DB.prepare(
      "INSERT INTO delete_pending(chat_id,message_id,attempts,next_retry,created_ts) VALUES(?,?,?,?,?) " +
      "ON CONFLICT(chat_id,message_id) DO UPDATE SET attempts=excluded.attempts, next_retry=excluded.next_retry")
      .bind(chatId, messageId, attempts, now + wait, created).run();
    return true; // durably tracked; caller may drop its pointer
  } catch (e) { return false; }
}
async function sweepDeletePending(env) {
  const now = Math.floor(Date.now() / 1000);
  let rows = [];
  try {
    const r = await env.DB.prepare(
      "SELECT chat_id,message_id FROM delete_pending WHERE next_retry<=? LIMIT 20")
      .bind(now).all();
    rows = (r && r.results) || [];
  } catch (e) { return 0; }
  let done = 0;
  for (const r of rows)
    if (await deleteStatusTracked(env, r.chat_id, r.message_id)) done++;
  return done;
}
function expectedWebhookUrl(env, origin) {
  const base = env.WORKER_URL ? env.WORKER_URL.replace(/\/+$/, "") : origin;
  return base ? `${base}/webhook` : "";
}
function webhookExact(info, env, origin) {
  const r = info && info.result;
  return !!(info && info.ok && r && r.url === expectedWebhookUrl(env, origin) &&
    Array.isArray(r.allowed_updates) && r.allowed_updates.length === 3 &&
    r.allowed_updates[0] === "message" && r.allowed_updates[1] === "callback_query" && r.allowed_updates[2] === "message_reaction");
}
// Arm-always in sleep (1.1.1): getWebhookInfo cannot prove the secret
// token, so every asleep cron tick re-sets the exact URL + secret +
// allowed_updates instead of trusting a merely non-empty URL. This
// repairs URL/allowed_updates drift and refreshes the secret each tick;
// pending updates are kept (drop_pending_updates:false).

const BOT_COMMANDS = [
  { command: "ping", description: "زنده بودن پل" },
  { command: "status", description: "وضعیت پل" },
  { command: "tokens", description: "مصرف توکن میوز" },
  { command: "cancel", description: "لغو پیام در صف" },
];
// Command menu must exist even if the listener never started cleanly
// (1.3.1): set both scopes, menu button for the owner chat, verify.
async function ensureBotMenu(env) {
  try {
    if (env.ALLOWED_USER_ID)
      await tg(env, "deleteMyCommands",
        { scope: { type: "chat", chat_id: Number(env.ALLOWED_USER_ID) } })
        .catch(() => {});
    for (const scope of [{ type: "default" }, { type: "all_private_chats" }]) {
      const out = await tg(env, "setMyCommands",
        { commands: BOT_COMMANDS, scope });
      if (!out.ok) return `fail:${safeErr(out.description || "setMyCommands", "setMyCommands")}`;
    }
    if (env.ALLOWED_USER_ID)
      await tg(env, "setChatMenuButton",
        { chat_id: Number(env.ALLOWED_USER_ID),
          menu_button: { type: "commands" } }).catch(() => {});
    const got = await tg(env, "getMyCommands",
      { scope: { type: "all_private_chats" } });
    const names = ((got && got.result) || []).map((c) => c.command);
    return names.join(",") === "ping,status,tokens,cancel"
      ? `ok:${names.join(",")}` : `fail:verify:${names.join(",")}`;
  } catch (e) { return `fail:${safeErr(e, "menu")}`; }
}

async function armWebhookExact(env, origin, opts = {}) {
  const want = expectedWebhookUrl(env, origin);
  if (!want) return "fail:no-worker-url";
  if (!env.WEBHOOK_SECRET) return "fail:no-webhook-secret";
  let drift = [];
  try {
    const info = await tg(env, "getWebhookInfo", {});
    const r = info && info.result;
    if (!r || r.url !== want) drift.push("url");
    if (!r || !Array.isArray(r.allowed_updates) || r.allowed_updates.length !== 3 || r.allowed_updates[0] !== "message" || r.allowed_updates[1] !== "callback_query" || r.allowed_updates[2] !== "message_reaction") drift.push("allowed_updates");
  } catch (e) { drift.push("info"); }
  if (!opts.force) {
    // Race guard: listener may have revived while we checked drift.
    const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
    if (poll && Math.floor(Date.now() / 1000) - Number(poll.v) < AWAKE_WINDOW)
      return "awake-no-arm";
  }
  const out = await tg(env, "setWebhook", {
    url: want, secret_token: env.WEBHOOK_SECRET,
    allowed_updates: ["message", "callback_query", "message_reaction"], drop_pending_updates: false,
  });
  if (!out.ok) return `fail:${safeErr(out.description || "setWebhook", "setWebhook")}`;
  try { if ((await getMeta(env, "webhook_armed")) !== "1") await setMeta(env, "webhook_armed", "1"); } catch (e) {}
  // Menu ensure is 5 extra Telegram calls; running it every asleep
  // cron tick (~10k calls/day) is needless rate-limit exposure.
  // Ensure only on webhook drift, forced /setup, or hourly (1.5.4);
  // the webhook itself is still re-armed every tick (arm-always).
  let menu = "skip:hourly";
  const menuAt = Number(await getMeta(env, "menu_ensured_at")) || 0;
  if (drift.length || opts.force || Math.floor(Date.now() / 1000) - menuAt >= 3600) {
    menu = await ensureBotMenu(env);
    if (menu.startsWith("ok:"))
      await setMeta(env, "menu_ensured_at", Math.floor(Date.now() / 1000)).catch(() => {});
  }
  return (drift.length ? `repaired:${drift.join("+")}+secret` : "armed-always:exact+secret-refreshed") + `;menu=${menu}`;
}
async function handleLocalCommand(env, msg, cmd) {
  const now = Math.floor(Date.now() / 1000);
  const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
  const wd = await watchdogStatus(env);
  const age = wd && wd.last_beat ? Math.max(0, Math.floor((Date.now() - wd.last_beat) / 1000))
    : (poll ? now - Number(poll.v) : null);
  const awake = age !== null && age < AWAKE_WINDOW;
  const ageText = age === null ? "نامشخص" : `${age} ثانیه`;
  let reply;
  if (cmd === "/ping") {
    reply = `🏓 pong — ${awake ? "بیدارم" : "خوابم"} (سن ضربان: ${ageText})`;
  } else if (cmd === "/status") {
    const n = await env.DB.prepare("SELECT COUNT(*) c FROM queue WHERE done=0").first();
    let webhookText = "نامشخص";
    try {
      const info = await tg(env, "getWebhookInfo", {});
      if (info && info.ok) webhookText = webhookExact(info, env, env.WORKER_URL) ? "True" : "False";
    } catch (e) {}
    reply = "📊 وضعیت پل\n" +
      `شنونده: ${awake ? "فعال" : "خواب"} (آخرین ضربان ${ageText} پیش)\n` +
      `صف محلی: نامشخص | claimed: ${(await effectiveClaimed(env, now)).claimed} | تایپینگ: نامشخص\n` +
      `pending ابری: ${n.c} | وب‌هوک مسلح: ${webhookText} | سن ضربان: ${ageText}\n` +
      "برای امنیت، فقط پیام‌های همین گفت‌وگو پردازش می‌شوند.";
  } else if (cmd === "/tokens") {
    let snap = null;
    try {
      const row = await env.DB.prepare("SELECT v FROM meta WHERE k='usage_snapshot'").first();
      if (row) snap = JSON.parse(row.v);
    } catch (e) {}
    if (snap && snap.weekly_used_pct !== undefined) {
      const used = snap.weekly_used_pct;
      const mins = Math.max(0, Math.floor((now - Number(snap.ts || now)) / 60));
      reply = "🪙 مصرف میوز\n" +
        `مصرف هفتگی رایگان: ${used}٪ (مانده: ${100 - used}٪)\n` +
        (snap.reset_text ? `بازنشانی سقف هفتگی: ${snap.reset_text}\n` : "") +
        (snap.extra_used_pct !== undefined
          ? `مصرف اضافه: ${snap.extra_used_pct}٪ استفاده شده` +
            (snap.extra_remaining_billions !== undefined ? `، ${snap.extra_remaining_billions} میلیارد توکن مانده` : "") + "\n"
          : "") +
        `${awake ? "بیدارم" : "خوابم"}؛ این آخرین مقدار ذخیره‌شده است (${mins} دقیقه پیش)${mins > 360 ? " و کهنه/منقضی است" : ""}. مدل بیدار نشد.`;
    } else {
      reply = "🪙 مصرف میوز\nهنوز مقدار ذخیره‌شده‌ای ندارم؛ مدل بیدار نشد.";
    }
  } else {
    const tombstoneWanted = Math.floor(Number(msg.message_id) || 0);
    const rows = await env.DB.prepare(
      "SELECT id,status_message_id,message_id FROM queue WHERE done=0 AND chat_id=? AND message_id IS NOT NULL AND message_id < ?")
      .bind(msg.chat.id, tombstoneWanted).all();
    const pending = rows.results || [];
    // Atomic batch: tombstone (monotonic) + queue cancel + generation.
    // A row inserted concurrently with message_id < tombstone is caught
    // by the UPDATE; its status bubble is cleared in the sweep below.
    const batch = [
      env.DB.prepare(
        "INSERT INTO meta(k,v) VALUES('cancel_before_message_id',?) " +
        "ON CONFLICT(k) DO UPDATE SET v=CAST(MAX(CAST(meta.v AS INTEGER), CAST(excluded.v AS INTEGER)) AS TEXT)")
        .bind(String(tombstoneWanted)),
      env.DB.prepare(
        "UPDATE queue SET done=1, acked_at=COALESCE(acked_at,?) WHERE done=0 AND chat_id=? AND message_id IS NOT NULL AND message_id < ?")
        .bind(now, msg.chat.id, tombstoneWanted),
      env.DB.prepare(
        "INSERT INTO meta(k,v) VALUES('cancel_requested',?) " +
        "ON CONFLICT(k) DO UPDATE SET v=CAST(MAX(CAST(meta.v AS INTEGER), CAST(excluded.v AS INTEGER)) AS TEXT)")
        .bind(String(tombstoneWanted)),
      env.DB.prepare(
        "INSERT INTO meta(k,v) VALUES('cancel_requested_at',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v")
        .bind(String(now)),
      env.DB.prepare(
        "INSERT INTO meta(k,v) VALUES('cancel_before_at',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v")
        .bind(String(now)),
    ];
    const results = await env.DB.batch(batch);
    const cancelledCount = (results[1] && results[1].meta && results[1].meta.changes) || 0;
    const tombstone = await cancelBeforeMessageId(env);
    // Delete status bubbles of actually-cancelled rows only; a preserved
    // newer row keeps its status. Then clear status_message_id.
    try {
      const dead = await env.DB.prepare(
        "SELECT id,status_message_id FROM queue WHERE done=1 AND chat_id=? AND message_id IS NOT NULL AND message_id < ? AND status_message_id IS NOT NULL")
        .bind(msg.chat.id, tombstone).all();
      for (const r of dead.results || []) {
        if (await deleteStatusTracked(env, msg.chat.id, r.status_message_id))
          await env.DB.prepare("UPDATE queue SET status_message_id=NULL WHERE id=?").bind(r.id).run();
      }
    } catch (e) {}
    await resetWakeBackoff(env);
    reply = cancelledCount
      ? `لغو شد؛ ${cancelledCount} پیام صف خواب کنار گذاشته شد و لغو کار محلی هم ثبت شد. مدل بیدار نشد.`
      : "درخواست لغو ثبت شد؛ اگر کاری در صف محلی باشد کنار گذاشته می‌شود. مدل بیدار نشد.";
  }
  await tg(env, "sendMessage", { chat_id: msg.chat.id, text: reply, reply_markup: BUTTONS }).catch(() => {});
  return Response.json({ ok: true, local_command: cmd, queued: false, wake: "none" });
}


// Receipt reaction (1.9.1): varied sleep ack after successful queue INSERT,
// before typing/status/wake email. Dedupe is independent (ack_reactions
// keyed by update_id) and the mark is inserted BEFORE the Telegram
// call: redelivery or API failure never retries. is_big=false; each
// burst message is separate; nothing removes it on reply/cancel.
// Content-aware varied sleep receipt (1.9.1): strong content gets its
// category emoji; otherwise sleep semantics rotate 😴/🌚/🥱. Rotated
// by message_id and never the same as the previous ack when the pool
// offers an alternative. Only Telegram-allowed reaction emojis.
const ACK_POOLS=[
  [["قربونت","قربان","عزیزم","دوستت دارم","عاشق","❤️","♥"],["❤️","🥰","😍","💘","😘"]],
  [["😂","🤣","خنده","خندید","😁"],["🤣","😁","🤪","😘"]],
  [["خسته","درد","غم","ناراحت","گریه","تنها","حالم بد","😢","😭"],["🤗","🙏","😢","❤️"]],
  [["عصبانی","حرص","کلافه","😡"],["🙈","🤨","🤗","😨"]],
  [["ممنون","مرسی","تشکر","دستت درد نکنه"],["🙏","❤️","👌","🫡"]],
  [["سلام","صبح بخیر","شب بخیر","چطوری","خوبی"],["🤗","😁","🫡","❤️"]],
  [["فیکس","کد","ریپو","باگ","تست","پیاده","چک کن","انجام بده","پل"],["👨‍💻","✍","🫡","👌","⚡"]],
  [["؟","?","چرا","چطور","چیه","کی ","کجا"],["🤔","👀","🤨","✍"]],
];
async function reactionChoice(env,msg,attachment){
  const t=String((msg&&(msg.text||msg.caption))||"");
  let pool=null;
  for(const [words,cands] of ACK_POOLS) if(words.some(w=>t.includes(w))){pool=cands;break;}
  if(!pool) pool=["😴","🌚","🥱"];
  let avoid=null;
  try{const last=await env.DB.prepare(
    "SELECT emoji FROM ack_reactions ORDER BY ts DESC, update_id DESC LIMIT 1").first();
    if(last)avoid=last.emoji;}catch(e){}
  const start=Math.abs(Number(msg&&msg.message_id)||0)%pool.length;
  for(let i=0;i<pool.length;i++){const c=pool[(start+i)%pool.length];if(c!==avoid)return c;}
  return pool[start];
}
async function ackReaction(env, upd, msg, emoji) {
  if (!Number.isInteger(upd && upd.update_id) || !msg || !msg.chat ||
      !Number.isInteger(msg.message_id)) return "skipped";
  let marked;
  try {
    marked = await env.DB.prepare(
      "INSERT OR IGNORE INTO ack_reactions(update_id,chat_id,message_id,emoji,ts) VALUES(?,?,?,?,?)")
      .bind(upd.update_id, msg.chat.id, msg.message_id, emoji,
            Math.floor(Date.now() / 1000)).run();
  } catch (e) { return "mark-failed"; }
  if (!marked.meta || !marked.meta.changes) return "duplicate";
  try {
    const out = await tg(env, "setMessageReaction", {
      chat_id: msg.chat.id, message_id: msg.message_id,
      reaction: [{ type: "emoji", emoji }], is_big: false });
    return out && out.ok ? "sent" : "rejected-no-retry";
  } catch (e) { return "failed-no-retry"; }
}

// --- 1.8.0: reactions in sleep: store only, never queue/wake ---
function reactionEmojis(lst) {
  const out = [];
  for (const r of Array.isArray(lst) ? lst : []) {
    if (!r || typeof r !== "object") continue;
    if (r.type === "emoji" && r.emoji) out.push(String(r.emoji));
    else if (r.type === "custom_emoji") out.push("[custom]");
    else if (r.type === "paid") out.push("⭐");
  }
  return out;
}
async function pendingReactions(env) {
  // Table-backed (1.9.24): meta read-modify-write could lose a
  // reaction stored concurrently with an ack. Legacy meta rows are
  // migrated once on read.
  try {
    const legacy = JSON.parse((await getMeta(env, "pending_reactions")) || "[]");
    if (Array.isArray(legacy) && legacy.length) {
      for (const r of legacy) {
        if (r && r.reply_for)
          await env.DB.prepare(
            "INSERT OR IGNORE INTO pending_reactions(reply_for,payload,ts) VALUES(?,?,?)")
            .bind(r.reply_for, JSON.stringify(r), r.ts || 0).run();
      }
      await setMeta(env, "pending_reactions", "[]");
    }
    const { results } = await env.DB.prepare(
      "SELECT payload FROM pending_reactions ORDER BY ts LIMIT 100").all();
    return (results || []).map((r) => {
      try { return JSON.parse(r.payload); } catch (e) { return null; }
    }).filter(Boolean);
  } catch (e) { return []; }
}
async function storeReaction(env, upd) {
  const rx = upd.message_reaction || {};
  const chat = rx.chat || {}, user = rx.user || {};
  if (String(chat.id) !== String(env.ALLOWED_USER_ID) ||
      String(user.id) !== String(env.ALLOWED_USER_ID) ||
      (chat.type && chat.type !== "private"))
    return "not-private-owner";
  const oldR = reactionEmojis(rx.old_reaction);
  const newR = reactionEmojis(rx.new_reaction);
  const mid = rx.message_id;
  const desc = newR.length && !oldR.length ? newR.join(" ")
    : oldR.length && !newR.length ? `برداشته شد (${oldR.join(" ")})`
    : `${oldR.join(" ") || "∅"} ← ${newR.join(" ") || "∅"}`;
  const item = { kind: "reaction", message_id: mid,
    reply_for: `rx-${upd.update_id}`, chat_id: chat.id, user_id: user.id,
    username: user.username || null,
    text: `[ری‌اکشن: ${desc} روی پیام ${mid}]`,
    reaction_old: oldR, reaction_new: newR, reaction_message_id: mid,
    context: { reaction: { old: oldR, new: newR, message_id: mid } },
    ts: rx.date || Math.floor(Date.now() / 1000),
    arrived_at: Math.floor(Date.now() / 1000) };
  const res = await env.DB.prepare(
    "INSERT OR IGNORE INTO pending_reactions(reply_for,payload,ts) VALUES(?,?,?)")
    .bind(item.reply_for, JSON.stringify(item), item.ts).run();
  await env.DB.prepare(
    "DELETE FROM pending_reactions WHERE reply_for NOT IN (SELECT reply_for FROM pending_reactions ORDER BY ts DESC LIMIT 100)").run();
  return (res.meta && res.meta.changes) ? "stored" : "duplicate";
}


// 1.9.4: exact sleep watchdog. The per-minute cron phase made the
// transition window 60-120s (message ownerless 59-118s). Each heartbeat
// now pulses a Durable Object alarm set exactly SLEEP_AFTER after that
// beat; the alarm runs the same watchdogTick the cron runs. Cron stays
// as fallback (binding absent / alarm failure). Constants unchanged:
// AWAKE_WINDOW=SLEEP_AFTER=LEASE_TTL=35 (aligned 1.9.5), poll gate 45.
async function pulseWatchdog(env) {
  if (!env.WATCHDOG) return "no-binding";
  try {
    const stub = env.WATCHDOG.get(env.WATCHDOG.idFromName("watchdog"));
    const r = await stub.fetch("https://watchdog/beat", { method: "POST" });
    if (r && r.ok) {
      // Clear a recorded pulse failure once pulses work again
      // (1.9.19, P2-8: the failure used to be swallowed whole).
      try {
        if (await getMeta(env, "watchdog_pulse_error"))
          await deleteMeta(env, ["watchdog_pulse_error"]);
      } catch (e) {}
      return "alarm-set";
    }
    throw new Error("watchdog beat HTTP " + (r && r.status));
  } catch (e) {
    // Observable, not swallowed: health exposes watchdog_pulse_error
    // and the cron fallback still arms the webhook meanwhile.
    try { console.error("pulseWatchdog failed:", safeErr(e, "watchdog")); } catch (e2) {}
    try {
      await setMeta(env, "watchdog_pulse_error",
        Math.floor(Date.now() / 1000) + ":" + safeErr(e, "watchdog"));
    } catch (e2) {}
    return "alarm-fail";
  }
}
async function watchdogStatus(env) {
  if (!env.WATCHDOG) return null;
  try {
    const stub = env.WATCHDOG.get(env.WATCHDOG.idFromName("watchdog"));
    const r = await stub.fetch("https://watchdog/status");
    return r && r.ok ? await r.json() : null;
  } catch (e) { return null; }
}

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    // Schema bootstrap only for authenticated traffic (queue secret or
    // Telegram webhook secret): unauthenticated requests must not burn
    // D1 quota or create tables (Sama P1-13).
    const authed = (await hasValidQueueSecret(req, env)) ||
      (url.pathname === "/webhook" && (await hasValidWebhookSecret(req, env)));
    if (authed) await ensureSchema(env);

    if (url.pathname === "/health") {
      // Public health is minimal: no cron/arm/cancel/tombstone/token
      // existence, no counts. Full health needs the queue secret
      // (listener/hook already send it).
      if (!(await hasValidQueueSecret(req, env)))
        return Response.json({ ok: true });
      const n = await env.DB.prepare("SELECT COUNT(*) c, MIN(ts) oldest FROM queue WHERE done=0").first();
      const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
      const now = Math.floor(Date.now() / 1000);
      const cronMeta = {};
      try {
        const rows = await env.DB.prepare(
          "SELECT k,v FROM meta WHERE k IN ('cron_last_tick','cron_heartbeat_age','cron_arm','cron_wake','unanswered_claimed_at','last_wake','usage_snapshot','arm_state')").all();
        for (const r of rows.results || []) cronMeta[r.k] = r.v;
      } catch (e) {}
      const eff = await effectiveClaimed(env, now);
      const claimedAt = eff.claimedAt;
      const wakeState = await readWakeState(env);
      const heartbeatAge = poll ? now - Number(poll.v) : null;
      const cronTick = Number(cronMeta.cron_last_tick) || 0;
      let usageAge = null;
      try { const u = JSON.parse(cronMeta.usage_snapshot || "null");
            if (u && u.ts) usageAge = now - Number(u.ts); } catch (e) {}
      let webhookInfo = null;
      try {
        const info = await tg(env, "getWebhookInfo", {});
        const r = (info && info.result) || {};
        webhookInfo = { ok: !!(info && info.ok), url: r.url || "",
          allowed_updates: r.allowed_updates || [],
          exact: webhookExact(info, env, url.origin),
          pending_update_count: r.pending_update_count || 0,
          last_error_date: r.last_error_date || null };
      } catch (e) { webhookInfo = { ok: false }; }
      return Response.json({ ok: true, version: BRIDGE_VERSION, pending: n.c, pending_reactions: (await pendingReactions(env)).length,
        oldest_pending_age_secs: n.oldest ? now - Number(n.oldest) : null,
        unanswered_claimed: eff.claimed,
        unanswered_claimed_raw: Number(await getMeta(env, "unanswered_claimed")) || 0,
        unanswered_claimed_max_id: eff.maxId || null,
        unanswered_claimed_at: claimedAt || null,
        unanswered_claimed_age_secs: claimedAt ? now - claimedAt : null,
        unanswered_claimed_ttl_secs: CLAIMED_TTL,
        unanswered_claimed_expires_at: claimedAt ? claimedAt + CLAIMED_TTL : null,
        claimed_wake: wakeState ? {
          attempts: wakeState.attempts, last_at: wakeState.last_at || null,
          next_at: wakeState.next_at || null, reason: wakeState.reason,
          window_count: wakeState.window.filter((x) => x > now - 3600).length,
          max_per_hour: WAKE_MAX_PER_HOUR, backoff_secs: WAKE_BACKOFF,
        } : { attempts: 0, last_at: null, next_at: null, reason: null,
              window_count: 0, max_per_hour: WAKE_MAX_PER_HOUR, backoff_secs: WAKE_BACKOFF },
        cancel_requested: eff.gen > 0, cancel_generation: eff.gen || null,
        cancel_before_message_id: await cancelBeforeMessageId(env),
        cron: { cron_last_tick: cronMeta.cron_last_tick || null,
                cron_heartbeat_age: cronMeta.cron_heartbeat_age || null,
                cron_arm: cronMeta.cron_arm || null,
                cron_wake: cronMeta.cron_wake || null },
        cron_arm: cronMeta.cron_arm || null, cron_wake: cronMeta.cron_wake || null,
        cron_age_secs: cronTick ? now - cronTick : null,
        cron_stale: !cronTick || now - cronTick > 180,
        arm_state: (() => { try { return JSON.parse(cronMeta.arm_state || "null"); } catch (e) { return null; } })(),
        last_wake: Number(cronMeta.last_wake) || null,
        last_wake_age_secs: cronMeta.last_wake ? now - Number(cronMeta.last_wake) : null,
        usage_snapshot_age_secs: usageAge,
        webhook: webhookInfo,
        config: { bot_token: !!env.BOT_TOKEN, webhook_secret: !!env.WEBHOOK_SECRET,
                  queue_secret: !!env.QUEUE_SECRET, gmail_password: !!env.GMAIL_APP_PASSWORD,
                  allowed_user_id: !!env.ALLOWED_USER_ID, worker_url: !!env.WORKER_URL,
                  wake_email: !!env.WAKE_EMAIL, from_email: !!env.FROM_EMAIL },
        last_poll_age_secs: heartbeatAge,
        watchdog_last_beat_age_secs: await (async () => { const wd = await watchdogStatus(env); return wd && wd.last_beat ? Math.max(0, Math.floor((Date.now() - wd.last_beat) / 1000)) : null; })(),
        watchdog_pulse_error: await getMeta(env, "watchdog_pulse_error").catch(() => null),
        commands: await (async () => { try {
          const g = await tg(env, "getMyCommands",
            { scope: { type: "all_private_chats" } });
          return ((g && g.result) || []).map((c) => c.command);
        } catch (e) { return null; } })(),
        awake: !!(poll && heartbeatAge < AWAKE_WINDOW),
        asleep: heartbeatAge === null || heartbeatAge >= SLEEP_AFTER });
    }

    if (url.pathname === "/heartbeat" && req.method === "POST") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      await rememberWorkerOrigin(env, url.origin);
      const now = Math.floor(Date.now() / 1000);
      const body = await req.json().catch(() => null);
      const unanswered = body && Number.isInteger(body.unanswered_claimed)
        ? Math.max(0, Math.min(1000, body.unanswered_claimed)) : null;
      const claimedMax = body && Number.isInteger(body.unanswered_claimed_max_id)
        ? Math.max(0, body.unanswered_claimed_max_id) : null;
      const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
      const prevAge = poll ? now - Number(poll.v) : null;
      if (!poll || now - Number(poll.v) >= 5)
        await env.DB.prepare(
          "INSERT INTO meta(k,v) VALUES('last_poll',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
        ).bind(String(now)).run();
      if (unanswered !== null) {
        await setMeta(env, "unanswered_claimed", unanswered);
        if (unanswered > 0) {
          const prevAt = Number(await getMeta(env, "unanswered_claimed_at")) || 0;
          if (!prevAt || now - prevAt >= 60)
            await setMeta(env, "unanswered_claimed_at", now);
          // Listener is alive again: a later sleep is a new episode, so
          // restart the gap schedule (rolling hourly cap is kept).
          const ws = await readWakeState(env);
          if (ws && ws.attempts > 0)
            await writeWakeState(env, { ...ws, attempts: 0, next_at: 0 });
        } else {
          await deleteMeta(env, ["unanswered_claimed_at", "unanswered_claimed_max_id"]);
          await resetWakeBackoff(env); // zero work resets backoff
        }
        if (claimedMax !== null && unanswered > 0)
          await setMeta(env, "unanswered_claimed_max_id", claimedMax);
      }
      const tombstone = body && Number.isInteger(body.cancel_before_message_id)
        ? await setCancelBeforeMessageId(env, body.cancel_before_message_id)
        : await cancelBeforeMessageId(env);
      // Return from sleep: reclaim Telegram immediately on the first
      // heartbeat (not at the next cron tick / 409), only on transition
      // or when the armed flag says the webhook is ours to delete.
      let reclaim = null;
      try {
        if (prevAge === null || prevAge >= LEASE_TTL || (await getMeta(env, "webhook_armed")) === "1") {
          const del = await tg(env, "deleteWebhook", { drop_pending_updates: false });
          reclaim = del && del.ok ? "deleted" : "delete-failed";
          if (del && del.ok) await setMeta(env, "webhook_armed", "0").catch(() => {});
        }
      } catch (e) { reclaim = "delete-failed"; }
      if (ctx && ctx.waitUntil) ctx.waitUntil(pulseWatchdog(env));
      return Response.json({ ok: true, awake: true, reclaim, unanswered_claimed: unanswered, cancel_requested: (await cancelGeneration(env)) > 0, cancel_generation: await cancelGeneration(env), cancel_before_message_id: tombstone });
    }

    if (url.pathname === "/cancel-ack" && req.method === "POST") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const body = await req.json().catch(() => null);
      const ackGen = body && Number.isInteger(body.cancel_generation)
        ? body.cancel_generation
        : (body && Number.isInteger(body.cancel_before_message_id)
            ? body.cancel_before_message_id : 0);
      const gen = await cancelGeneration(env);
      // Only clear a generation the listener actually applied; a newer
      // claimed batch / newer cancel must not be suppressed by a stale ack.
      if (ackGen > 0 && gen > 0 && gen <= ackGen) {
        await env.DB.batch([
          env.DB.prepare("DELETE FROM meta WHERE k='cancel_requested' AND CAST(v AS INTEGER) <= ?").bind(ackGen),
          env.DB.prepare("DELETE FROM meta WHERE k='cancel_requested_at'"),
        ]);
        const eff = await effectiveClaimed(env, Math.floor(Date.now() / 1000));
        if (!eff.claimed) {
          await env.DB.batch([
            env.DB.prepare("INSERT INTO meta(k,v) VALUES('unanswered_claimed','0') ON CONFLICT(k) DO UPDATE SET v='0'"),
            env.DB.prepare("DELETE FROM meta WHERE k='unanswered_claimed_at'"),
            env.DB.prepare("DELETE FROM meta WHERE k='unanswered_claimed_max_id'"),
            env.DB.prepare("DELETE FROM meta WHERE k='wake_backoff_state'"),
          ]);
        }
      }
      const eff2 = await effectiveClaimed(env, Math.floor(Date.now() / 1000));
      return Response.json({ ok: true, cancel_requested: eff2.gen > 0,
        cancel_generation: eff2.gen || null,
        unanswered_claimed: eff2.claimed,
        cancel_before_message_id: await cancelBeforeMessageId(env) });
    }

    if (url.pathname === "/cancel-tombstone" && req.method === "POST") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const body = await req.json().catch(() => null);
      const tombstone = await setCancelBeforeMessageId(env, body && body.cancel_before_message_id);
      return Response.json({ ok: true, cancel_before_message_id: tombstone });
    }

    if (url.pathname === "/usage-cache" && req.method === "POST") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const body = await req.json().catch(() => null);
      const num = (v) => (typeof v === "number" && isFinite(v) ? v : undefined);
      const snap = { ts: Math.floor(Date.now() / 1000),
        weekly_used_pct: num(body && body.weekly_used_pct),
        reset_text: typeof (body && body.reset_text) === "string" ? body.reset_text.slice(0, 80) : undefined,
        extra_used_pct: num(body && body.extra_used_pct),
        extra_remaining_billions: num(body && body.extra_remaining_billions) };
      const inRange = (v, lo, hi) => v === undefined || (v >= lo && v <= hi);
      if (snap.weekly_used_pct === undefined ||
          !inRange(snap.weekly_used_pct, 0, 100) ||
          !inRange(snap.extra_used_pct, 0, 100) ||
          !inRange(snap.extra_remaining_billions, 0, 100000))
        return Response.json({ ok: false, error: "bad snapshot" }, { status: 400 });
      await env.DB.prepare(
        "INSERT INTO meta(k,v) VALUES('usage_snapshot',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
      ).bind(JSON.stringify(snap)).run();
      return Response.json({ ok: true, cached: true, ts: snap.ts });
    }

    if (url.pathname === "/webhook-off" && req.method === "POST") {
      // Awake mode: Muse polls Telegram directly (getUpdates), which cannot
      // coexist with a webhook. Pending updates are kept, not dropped.
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const out = await tg(env, "deleteWebhook", { drop_pending_updates: false });
      return Response.json({ deleteWebhook: out.ok, description: out.description || null });
    }

    if (url.pathname === "/webhook-info" && req.method === "GET") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const out = await tg(env, "getWebhookInfo", {});
      const r = out.result || {};
      return Response.json({ ok: out.ok, url: r.url || "",
        allowed_updates: r.allowed_updates || [],
        exact: webhookExact(out, env, url.origin),
        pending_update_count: r.pending_update_count || 0 });
    }

    if (url.pathname === "/setup" && req.method === "POST") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      await rememberWorkerOrigin(env, url.origin);
      const arm = await armWebhookExact(env, url.origin, { force: true });
      return Response.json({ setWebhook: !arm.startsWith("fail:"), arm, description: arm.startsWith("fail:") ? arm.slice(5) : null });
    }

    if (url.pathname === "/webhook" && req.method === "POST") {
      if (!(await hasValidWebhookSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const upd = await req.json().catch(() => null);
      if (upd && upd.message_reaction) {
        // Sleep reaction (1.8.0): store only. No queue row, no typing,
        // no status, no wake email, no model token. The awake listener
        // drains it into pending-reactions and attaches to next item.
        const stored = await storeReaction(env, upd);
        return Response.json({ ok: true, reaction: stored, wake: "none" });
      }
      let msg = upd && upd.message;
      let callback = null;
      if (!msg && upd && upd.callback_query) {
        const cb = upd.callback_query;
        // Stop the client spinner promptly, even if ignored below.
        await tg(env, "answerCallbackQuery",
          { callback_query_id: cb.id }).catch(() => {});
        const m = cb.message || {};
        const label = buttonLabel(m, cb.data || "");
        callback = { data: String(cb.data || ""), label,
                     reply_for: `cb-${upd.update_id}` };
        msg = { message_id: m.message_id, date: Math.floor(Date.now() / 1000),
          chat: m.chat, from: cb.from,
          text: label ? `[دکمه: ${label}]` + (label !== callback.data ? ` (${callback.data})` : "")
                      : `[دکمه: ${callback.data}]`,
          _callback_message: m };
        if (!callback.data) return Response.json({ ok: true, ignored: "empty-callback" });
      }
      if (!msg || !msg.from) return Response.json({ ok: true, ignored: "no-message" });
      if (!isPrivateOwner(msg, env))
        return Response.json({ ok: true, ignored: "not-private-owner" });
      if (callback && callback.data === "__cancel__") {
        // Glass cancel under status (1.9.2): fully local in sleep too;
        // status message_id is newer than the queued user message, so
        // the /cancel tombstone generation cancels exactly that work.
        if (Number.isInteger(upd.update_id)) {
          const seen = await env.DB.prepare(
            "INSERT OR IGNORE INTO local_commands(update_id,ts) VALUES(?,?)")
            .bind(upd.update_id, Math.floor(Date.now() / 1000)).run();
          if (!seen.meta || !seen.meta.changes)
            return Response.json({ ok: true, ignored: "duplicate-cancel" });
        }
        try { return await handleLocalCommand(env, msg, "/cancel"); }
        catch (e) {
          if (Number.isInteger(upd.update_id))
            await env.DB.prepare("DELETE FROM local_commands WHERE update_id=?")
              .bind(upd.update_id).run().catch(() => {});
          throw e;
        }
      }
      const cmd = localCommand(msg, env);
      if (cmd) {
        if (Number.isInteger(upd.update_id)) {
          const seen = await env.DB.prepare(
            "INSERT OR IGNORE INTO local_commands(update_id,ts) VALUES(?,?)")
            .bind(upd.update_id, Math.floor(Date.now() / 1000)).run();
          if (!seen.meta || !seen.meta.changes)
            return Response.json({ ok: true, ignored: "duplicate-command" });
        }
        try { return await handleLocalCommand(env, msg, cmd); }
        catch (e) {
          if (Number.isInteger(upd.update_id))
            await env.DB.prepare("DELETE FROM local_commands WHERE update_id=?")
              .bind(upd.update_id).run().catch(() => {});
          throw e;
        }
      }
      if (!callback && msg.message_id && msg.message_id < await cancelBeforeMessageId(env))
        return Response.json({ ok: true, ignored: "cancelled-before" });
      let attachment = null, fileId = null, fileName = null, fileSize = null;
      for (const f of ["document", "photo", "video", "audio", "voice", "animation", "video_note", "sticker"]) {
        if (msg[f]) {
          const a = f === "photo"
            ? (Array.isArray(msg[f]) && msg[f].length ? msg[f][msg[f].length - 1] : null)
            : msg[f];
          if (!a || typeof a !== "object") { attachment = f; break; }
          attachment = f; fileId = a.file_id || null; fileName = a.file_name || null;
          fileSize = a.file_size || null;
          break;
        }
      }
      let text = msg.text || msg.caption || "";
      if (attachment === "sticker" && !text)
        text = "[استیکر]" + (msg.sticker && msg.sticker.emoji ? " " + msg.sticker.emoji : "");
      if (!text && !attachment)
        return Response.json({ ok: true, ignored: "empty-or-service" });
      const inserted = await env.DB.prepare(
        `INSERT OR IGNORE INTO queue(update_id,message_id,chat_id,user_id,username,text,attachment,file_id,file_name,file_size,ts,context,reply_for,callback_data)
         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
      ).bind(upd.update_id, msg.message_id, msg.chat.id, msg.from.id, msg.from.username || null,
             text, attachment, fileId, fileName, fileSize,
             msg.date || Math.floor(Date.now() / 1000),
             JSON.stringify(callback ? { callback: { data: callback.data,
               label: callback.label, message: ctxMessage(msg._callback_message) } }
               : messageContext(msg)),
             callback ? callback.reply_for : String(msg.message_id),
             callback ? callback.data : null).run();
      if (!inserted.meta || !inserted.meta.changes) {
        // Redelivery of a still-pending row: retry status/wake (capped
        // by wakeEmail backoff) instead of silently dropping it.
        const row = await env.DB.prepare(
          "SELECT done,status_message_id FROM queue WHERE update_id=?")
          .bind(upd.update_id).first();
        if (row && !row.done) {
          if (!callback) await ackReaction(env, upd, msg, await reactionChoice(env, msg, attachment));
          if (!row.status_message_id) {
            const claim = await env.DB.prepare(
              "UPDATE queue SET status_message_id=-1 WHERE update_id=? AND status_message_id IS NULL")
              .bind(upd.update_id).run();
            if (claim.meta && claim.meta.changes) {
              const st = await tg(env, "sendMessage", { chat_id: msg.chat.id,
                text: "⏳ پیامت رسید، دارم جواب می‌دم…", reply_markup: STATUS_CANCEL });
              const sid = st && st.result && st.result.message_id;
              await env.DB.prepare(
                "UPDATE queue SET status_message_id=? WHERE update_id=? AND status_message_id=-1")
                .bind(sid || null, upd.update_id).run();
            }
          }
          const pc = await env.DB.prepare("SELECT COUNT(*) c FROM queue WHERE done=0").first();
          const eff = await effectiveClaimed(env, Math.floor(Date.now() / 1000));
          const wake = await wakeEmail(env, {
            reason: eff.claimed > 0 ? "pending+claimed" : "pending",
            pending: pc ? Number(pc.c) || 1 : 1, unansweredClaimed: eff.claimed });
          return Response.json({ ok: true, ignored: "duplicate-pending", wake });
        }
        return Response.json({ ok: true, ignored: "duplicate" });
      }
      // 😴 receipt after successful INSERT, before typing/status/
      // wake email (1.9.0). Callback/command/button/edit/empty and
      // cancelled-before never reach here.
      if (!callback) await ackReaction(env, upd, msg, await reactionChoice(env, msg, attachment));
      // Instant live-status message (Telegram has no custom status text;
      // an editable message is the closest equivalent). The agent edits
      // it at milestones and deletes it when the reply is sent.
      // Typing on top plus live-status message inside the chat.
      await tg(env, "sendChatAction", { chat_id: msg.chat.id, action: "typing" })
        .catch(() => {});
      // Delete earlier pending status bubbles first so rapid messages do
      // not stack stale statuses in the chat.
      try {
        const olds = await env.DB.prepare(
          "SELECT id,status_message_id FROM queue WHERE done=0 AND chat_id=? AND status_message_id IS NOT NULL AND update_id<>? LIMIT 20"
        ).bind(msg.chat.id, upd.update_id).all();
        for (const o of olds.results || []) {
          if (await deleteStatusTracked(env, msg.chat.id, o.status_message_id))
            await env.DB.prepare("UPDATE queue SET status_message_id=NULL WHERE id=?")
              .bind(o.id).run();
        }
      } catch (e) {}
      try {
        // Neutral wording, same as awake mode: this webhook can also fire
        // during a transition while Muse is already awake, so never claim
        // she was asleep.
        const claim = await env.DB.prepare(
          "UPDATE queue SET status_message_id=-1 WHERE update_id=? AND status_message_id IS NULL")
          .bind(upd.update_id).run();
        if (claim.meta && claim.meta.changes) {
          const st = await tg(env, "sendMessage", { chat_id: msg.chat.id,
            text: "⏳ پیامت رسید، دارم جواب می‌دم…", reply_markup: STATUS_CANCEL });
          const sid = st && st.result && st.result.message_id;
          await env.DB.prepare(
            "UPDATE queue SET status_message_id=? WHERE update_id=? AND status_message_id=-1")
            .bind(sid || null, upd.update_id).run();
        }
      } catch (e) {}
      // File too big: tell the user right away.
      if (fileSize && fileSize > MAX_FILE) {
        await tg(env, "sendMessage", { chat_id: msg.chat.id,
          text: "فایل بالای ۲۰ مگابایته و نمی‌تونم دانلودش کنم؛ پیامت رسید ولی فایل رو کوچک‌تر بفرست.", reply_markup: BUTTONS });
      }
      // Keep "typing…" alive through the wake gap (see typingLoop). Start
      // before the wake email so pulses continue during SMTP too.
      if (ctx && ctx.waitUntil)
        ctx.waitUntil(typingLoop(env, msg.chat.id, upd.update_id, 60));
      let pendingNow = 1, claimedNow = 0;
      try {
        const pc = await env.DB.prepare("SELECT COUNT(*) c FROM queue WHERE done=0").first();
        if (pc) pendingNow = Number(pc.c) || 1;
        claimedNow = (await effectiveClaimed(env, Math.floor(Date.now() / 1000))).claimed;
      } catch (e) {}
      const wake = await wakeEmail(env, {
        reason: claimedNow > 0 ? "pending+claimed" : "pending",
        pending: pendingNow, unansweredClaimed: claimedNow,
      });
      return Response.json({ ok: true, queued: true, wake });
    }

    if (url.pathname === "/test-wake" && req.method === "POST") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      // Default respects the awake check (returns "awake-no-email" and sends
      // nothing while Muse is polling); ?force=1 sends a real test email.
      return Response.json({ wake: await wakeEmail(env, url.searchParams.get("force") === "1") });
    }

    if (url.pathname === "/queue" && req.method === "GET") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const afterId = Math.max(0, Math.floor(Number(url.searchParams.get("after_id")) || 0));
      const limit = Math.max(1, Math.min(200,
        Math.floor(Number(url.searchParams.get("limit")) || 50)));
      const nowQ = Math.floor(Date.now() / 1000);
      const { results } = await env.DB.prepare(
        "SELECT * FROM queue WHERE done=0 AND id > ? AND COALESCE(claimed_until,0) <= ? ORDER BY id LIMIT ?")
        .bind(afterId, nowQ, limit + 1).all();
      const items = (results || []).slice(0, limit);
      // Claim lease (1.9.24): a second drain cannot take the same
      // rows for 120s; ack or lease expiry releases them.
      let won = items;
      if (items.length) {
        const res = await env.DB.batch(items.map((it) => env.DB.prepare(
          "UPDATE queue SET claimed_until=? WHERE id=? AND done=0 AND COALESCE(claimed_until,0) <= ?")
          .bind(nowQ + 120, it.id, nowQ)));
        won = items.filter((it, i) => res[i] && res[i].meta && res[i].meta.changes);
      }
      return Response.json({ ok: true, items: won,
        next_after_id: items.length ? items[items.length - 1].id : afterId,
        has_more: (results || []).length > limit });
    }

    if (url.pathname === "/reactions" && req.method === "GET") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      return Response.json({ ok: true, items: await pendingReactions(env) });
    }
    if (url.pathname === "/reactions/ack" && req.method === "POST") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const body = await req.json().catch(() => ({}));
      const ids = new Set(Array.isArray(body && body.ids) ? body.ids : []);
      for (const id of ids)
        await env.DB.prepare(
          "DELETE FROM pending_reactions WHERE reply_for=?").bind(id).run();
      const rows = await pendingReactions(env);
      return Response.json({ ok: true, remaining: rows.length });
    }
    if (url.pathname === "/queue/ack" && req.method === "POST") {
      if (!(await hasValidQueueSecret(req, env)))
        return new Response("forbidden", { status: 403 });
      const body = await req.json().catch(() => ({}));
      const ids = [...new Set(body && Array.isArray(body.ids)
        ? body.ids.filter((id) => Number.isInteger(id) && id > 0) : [])].slice(0, 200);
      let acked = 0;
      if (ids.length) {
        const nowAck = Math.floor(Date.now() / 1000);
        const res = await env.DB.batch(ids.map((id) =>
          env.DB.prepare(
            "UPDATE queue SET done=1, acked_at=COALESCE(acked_at,?) WHERE id=? AND done=0")
            .bind(nowAck, id)));
        acked = res.reduce((a, r) => a + ((r.meta && r.meta.changes) || 0), 0);
      }
      return Response.json({ ok: true, acked, requested: ids.length });
    }

    return new Response("not found", { status: 404 });
  },

  // Sleep watchdog (cron, every minute): while Muse is awake she polls
  // Telegram directly and sends heartbeats; the webhook is OFF then. If the
  // heartbeat stops (environment asleep/replaced), restore the webhook so
  // the next message queues here and the wake email fires. Pending updates
  // Telegram held meanwhile are delivered to the webhook (not dropped).

  async scheduled(event, env, ctx) {
    await watchdogTick(env, ctx, "cron");
  },
};

async function watchdogTick(env, ctx, source) {
    await ensureSchema(env);
    // Watchdog FIRST: check the heartbeat and re-arm the webhook before
    // anything slow. Previously the typing keeper was awaited first, which
    // could delay setWebhook by nearly a minute.
    const now = Math.floor(Date.now() / 1000);
    const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
    const heartbeatAge = poll ? now - Number(poll.v) : null;
    const asleep = heartbeatAge === null || heartbeatAge >= SLEEP_AFTER;
    // Single armer: with the DO binding, only the alarm arms/reclaims;
    // cron is a failure fallback (arms only at lease+60 if alarm died)
    // and otherwise just does claimed-wake/typing/cleanup bookkeeping.
    const cronFallbackOnly = source === "cron" && !!env.WATCHDOG;
    let arm = asleep ? "pending" : "awake-no-arm";
    if (source === "alarm") {
      try { await setMeta(env, "alarm_last_tick", now); } catch (e) {}
    }
    if (cronFallbackOnly && asleep) {
      // True single-armer (1.9.24): cron arms only when the DO alarm
      // stamp is stale (>120s) or absent on a fresh install with no
      // heartbeat yet; otherwise the alarm owns arming.
      const alarmAt = Number(await getMeta(env, "alarm_last_tick")) || 0;
      if (alarmAt && now - alarmAt <= 120) arm = "alarm-owns-arm";
      else if (!alarmAt && heartbeatAge !== null && heartbeatAge < LEASE_TTL + 60)
        arm = "alarm-owns-arm";
    }
    try { await sweepDeletePending(env); } catch (e) {}
    if (!cronFallbackOnly && !asleep && heartbeatAge !== null && heartbeatAge < AWAKE_WINDOW) {
      // Awake reclaim: a webhook armed during a transition must not
      // keep stealing updates from the polling listener (409 loop).
      try {
        const info = await tg(env, "getWebhookInfo", {});
        if (webhookExact(info, env, await storedWorkerOrigin(env))) {
          const del = await tg(env, "deleteWebhook", { drop_pending_updates: false });
          if (del && del.ok) await setMeta(env, "webhook_armed", "0").catch(() => {});
          arm = del && del.ok ? "awake-reclaimed" : `fail:${safeErr(del && del.description, "deleteWebhook")}`;
        }
      } catch (e) { arm = `fail:${safeErr(e, "reclaim")}`; }
    }
    if (asleep && arm === "pending") {
      // Arm-failure backoff + alert state: repeated setWebhook failures
      // back off 1/2/4/8/15min instead of hammering every tick; the
      // failure stays visible in auth health (arm_state/alert).
      let armState = null;
      try { armState = JSON.parse((await getMeta(env, "arm_state")) || "null"); } catch (e) {}
      if (armState && armState.next_at && now < armState.next_at) {
        arm = `backoff-until:${armState.next_at}`;
      } else {
        try { arm = await armWebhookExact(env, await storedWorkerOrigin(env)); }
        catch (e) { arm = `fail:${safeErr(e, "arm")}`; }
        try {
          if (arm.startsWith("fail:")) {
            const attempts = ((armState && armState.attempts) || 0) + 1;
            const gap = WAKE_BACKOFF[Math.min(attempts - 1, WAKE_BACKOFF.length - 1)];
            await setMeta(env, "arm_state", JSON.stringify(
              { attempts, last_at: now, next_at: now + gap, alert: arm }));
          } else if (armState) {
            await deleteMeta(env, ["arm_state"]);
          }
        } catch (e) {}
      }
    }
    // Record every tick so a silent cron/arm failure is diagnosable
    // from /health instead of invisible (live incident: no queue row,
    // no wake email, no trace of why the webhook never armed).
    try {
      await env.DB.batch([
        ["cron_last_tick", String(now)],
        ["cron_heartbeat_age", heartbeatAge === null ? "" : String(heartbeatAge)],
        ["cron_arm", arm],
      ].map(([k, v]) => env.DB.prepare(
        "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
      ).bind(k, v)));
    } catch (e) {}
    // Claimed-but-unanswered wake (observed on one install, 2026-12-28): a batch
    // can be claimed locally, then the environment sleeps before the
    // reply lands; cloud pending is 0, so nobody woke the model again.
    // The listener reports unanswered_claimed (+timestamp) in every
    // heartbeat. Verified defects fixed here: identical pending/claimed
    // email text, no TTL, and a wake email every tick (only the 30s
    // debounce). Now the reason/counts go in the email, claimed work
    // expires CLAIMED_TTL after its last heartbeat report, and cron
    // wake retries back off 1,2,4,8,15 min, max 6/hour rolling.
    // Reset on zero work and on cancel; pending rows never expire.
    let cronWake = asleep ? "none" : "awake-no-wake";
    if (asleep) {
      try {
        const n = await env.DB.prepare("SELECT COUNT(*) c FROM queue WHERE done=0").first();
        const pending = n ? Number(n.c) || 0 : 0;
        let claimed = Number(await getMeta(env, "unanswered_claimed")) || 0;
        let claimedAt = Number(await getMeta(env, "unanswered_claimed_at")) || 0;
        const effCron = await effectiveClaimed(env, now);
        const cancelled = effCron.gen > 0 && effCron.maxId > 0 && effCron.maxId <= effCron.gen;
        if (claimed > 0 && !claimedAt) {
          // Legacy count with no timestamp: it was reported at or
          // before the last heartbeat, so that is its TTL origin.
          claimedAt = poll ? Number(poll.v) || now : now;
          await setMeta(env, "unanswered_claimed_at", claimedAt);
        }
        if (claimed > 0 && now - claimedAt > CLAIMED_TTL) {
          claimed = 0;
          cronWake = "expired-claimed";
          await setMeta(env, "unanswered_claimed", 0);
          await deleteMeta(env, ["unanswered_claimed_at"]);
          if (!pending) await resetWakeBackoff(env);
        }
        claimed = effCron.claimed;
        const claimedWork = claimed > 0;
        if (cancelled && !pending && !claimedWork) {
          if (claimed > 0) cronWake = "cancelled-claimed";
          await resetWakeBackoff(env);
        } else if (pending > 0 || claimedWork) {
          const state = await readWakeState(env);
          const window = state
            ? state.window.filter((t) => t > now - 3600) : [];
          if (state && now < state.next_at) {
            cronWake = `backoff-until:${state.next_at}`;
          } else if (window.length >= WAKE_MAX_PER_HOUR) {
            const nextAt = window[0] + 3600;
            await writeWakeState(env, { ...state, window, next_at: nextAt });
            cronWake = `backoff-until:${nextAt}`;
          } else {
            const reason = pending > 0 && claimedWork
              ? "pending+claimed" : claimedWork ? "claimed" : "pending";
            const out = await wakeEmail(env, {
              reason, pending, unansweredClaimed: claimedWork ? claimed : 0,
            });
            cronWake = `${reason}:${out}`;
          }
        } else if (!pending && !claimed) {
          await resetWakeBackoff(env);
        }
      } catch (e) {
        cronWake = `fail:${safeErr(e, "cron")}`;
      }
    }
    try { await setMeta(env, "cron_wake", cronWake); } catch (e) {}
    // Typing keeper: while a sleep-mode message is unacked and recent,
    // pulse typing for most of this minute (the webhook's waitUntil loop
    // covers the first ~60s; this covers every minute after, until ack or
    // the 15-minute cap). Runs even if heartbeats resumed — duplicate pulses
    // with the local refresher are harmless, and ack (right after the
    // reply) stops both. Runs via waitUntil so it never delays the watchdog;
    // the fallback await is only for runtimes without ctx.waitUntil.
    const typingTask = (async () => {
      try {
        const now0 = Math.floor(Date.now() / 1000);
        const pending = await env.DB.prepare(
          "SELECT update_id, chat_id, ts FROM queue WHERE done=0 AND ts > ? ORDER BY ts DESC, id DESC LIMIT 1"
        ).bind(now0 - 900).first();
        const age = pending ? now0 - Number(pending.ts) : 900;
        if (pending && age < 900)
          await typingLoop(env, pending.chat_id, pending.update_id,
                           Math.min(60, 900 - age));
      } catch (e) {}
    })();
    // Lightweight queue cleanup (at most once an hour, see cleanupOldQueue).
    const cleanupTask = (async () => {
      try { await cleanupOldQueue(env); } catch (e) {}
    })();
    if (ctx && ctx.waitUntil) {
      ctx.waitUntil(typingTask);
      ctx.waitUntil(cleanupTask);
    } else {
      await cleanupTask;
      await typingTask;
    }
  try { await setMeta(env, "watchdog_last_source", source || "cron"); } catch (e) {}
}

export class WatchdogAlarm {
  constructor(state, env) { this.state = state; this.env = env; }
  async fetch(req) {
    if (req && new URL(req.url).pathname === "/status") {
      const last = Number(await this.state.storage.get("last_beat")) || 0;
      return Response.json({ ok: true, last_beat: last || null,
        alarm_at: last ? last + LEASE_TTL * 1000 : null });
    }
    const now = Date.now();
    await this.state.storage.put("last_beat", now);
    await this.state.storage.setAlarm(now + SLEEP_AFTER * 1000);
    return Response.json({ ok: true, alarm_at: now + SLEEP_AFTER * 1000 });
  }
  async alarm() {
    const last = Number(await this.state.storage.get("last_beat")) || 0;
    const now = Date.now();
    if (last && now - last < (SLEEP_AFTER - 2) * 1000) {
      // Early alarm (a newer beat already pushed the deadline out):
      // reschedule to the lease expiry, but never overwrite an
      // earlier alarm a beat set in the meantime (1.9.19, P2-8).
      const target = last + SLEEP_AFTER * 1000;
      const existing = await this.state.storage.getAlarm();
      if (!existing || existing > target)
        await this.state.storage.setAlarm(target);
      return;
    }
    await ensureSchema(this.env);
    await watchdogTick(this.env, null, "alarm");
    // Keep ticking every 60s while asleep (arm backoff / wake retries),
    // anchored to the transition, not the cron phase. But a heartbeat
    // that landed DURING the tick already set its own alarm at
    // last_beat+35s; overwriting it with now+60s delayed the exact
    // transition by up to ~25s (P2-8). Keep any sooner future alarm.
    const existing = await this.state.storage.getAlarm();
    const target = Date.now() + 60000;
    if (!existing || existing <= Date.now() || existing > target)
      await this.state.storage.setAlarm(target);
  }
}
