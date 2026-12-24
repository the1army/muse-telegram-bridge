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
// Grace periods (owner, 2026-12-24): a momentary listener/heartbeat gap
// must NOT flip to Cloudflare + wake email mid-conversation. The listener
// itself heartbeats every 20s; only a long silence means real sleep.
const AWAKE_WINDOW = 120; // heartbeat this recent => awake/transitioning: no wake email
const SLEEP_AFTER = 180; // no heartbeat this long => asleep: cron restores webhook

async function ensureSchema(env) {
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
  try {
    await env.DB.prepare(
      `ALTER TABLE queue ADD COLUMN status_message_id INTEGER`).run();
  } catch (e) { /* column already exists */ }
}

async function tg(env, method, params) {
  const r = await fetch(`https://api.telegram.org/bot${env.BOT_TOKEN}/${method}`, {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify(params),
  });
  return r.json().catch(() => ({ ok: false }));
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
      const { value, done } = await reader.read();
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
    if (expect && !r.startsWith(expect)) throw new Error("smtp " + line.slice(0, 12) + ": " + r.slice(0, 120));
    return r;
  }
  try {
    const greet = await readReply();
    if (!greet.startsWith("220")) throw new Error("smtp greet: " + greet.slice(0, 120));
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
    if (!r.startsWith("250")) throw new Error("smtp data: " + r.slice(0, 120));
    await cmd("QUIT", "221").catch(() => {});
    return "sent";
  } finally {
    try { await socket.close(); } catch (e) {}
  }
}

async function wakeEmail(env, force = false) {
  if (!env.GMAIL_APP_PASSWORD) return "no-gmail-password";
  const now = Math.floor(Date.now() / 1000);
  if (!force) {
    const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
    if (poll && now - Number(poll.v) < AWAKE_WINDOW) return "awake-no-email";
  }
  const last = await env.DB.prepare("SELECT v FROM meta WHERE k='last_wake'").first();
  if (last && now - Number(last.v) < 30) return "debounced";
  await env.DB.prepare(
    "INSERT INTO meta(k,v) VALUES('last_wake',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
  ).bind(String(now)).run();
  try {
    return await smtpSend(env, "پیام تازه در تلگرام — بیدار شو",
      "کاربر در ربات تلگرام پیام داد. صف را از پل کلودفلر بردار و جواب را فقط در تلگرام بده.");
  } catch (e) {
    return "smtp-error:" + String(e && e.message || e).slice(0, 140);
  }
}

// Typing keeper: a single sendChatAction expires after ~5s, and in sleep
// mode nobody refreshed it until Muse woke and the local refresher
// started — so the owner saw no typing for the whole wake gap. The webhook
// handler keeps pulsing via waitUntil, and the per-minute cron continues
// the pulses while the queue item is unacked (capped at 6 min from the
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

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    await ensureSchema(env);

    if (url.pathname === "/health") {
      const n = await env.DB.prepare("SELECT COUNT(*) c FROM queue WHERE done=0").first();
      const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
      const now = Math.floor(Date.now() / 1000);
      return Response.json({ ok: true, pending: n.c,
        last_poll_age_secs: poll ? now - Number(poll.v) : null,
        awake: !!(poll && now - Number(poll.v) < AWAKE_WINDOW),
        has_bot_token: !!env.BOT_TOKEN, has_gmail: !!env.GMAIL_APP_PASSWORD });
    }

    if (url.pathname === "/heartbeat" && req.method === "POST") {
      if (req.headers.get("Authorization") !== `Bearer ${env.QUEUE_SECRET}`)
        return new Response("forbidden", { status: 403 });
      const now = Math.floor(Date.now() / 1000);
      const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
      if (!poll || now - Number(poll.v) >= 15)
        await env.DB.prepare(
          "INSERT INTO meta(k,v) VALUES('last_poll',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
        ).bind(String(now)).run();
      return Response.json({ ok: true, awake: true });
    }

    if (url.pathname === "/webhook-off" && req.method === "POST") {
      // Awake mode: Muse polls Telegram directly (getUpdates), which cannot
      // coexist with a webhook. Pending updates are kept, not dropped.
      if (req.headers.get("Authorization") !== `Bearer ${env.QUEUE_SECRET}`)
        return new Response("forbidden", { status: 403 });
      const out = await tg(env, "deleteWebhook", { drop_pending_updates: false });
      return Response.json({ deleteWebhook: out.ok, description: out.description || null });
    }

    if (url.pathname === "/webhook-info" && req.method === "GET") {
      if (req.headers.get("Authorization") !== `Bearer ${env.QUEUE_SECRET}`)
        return new Response("forbidden", { status: 403 });
      const out = await tg(env, "getWebhookInfo", {});
      const r = out.result || {};
      return Response.json({ ok: out.ok, url: r.url || "",
        pending_update_count: r.pending_update_count || 0 });
    }

    if (url.pathname === "/setup" && req.method === "POST") {
      if (req.headers.get("Authorization") !== `Bearer ${env.QUEUE_SECRET}`)
        return new Response("forbidden", { status: 403 });
      const hook = `${url.origin}/webhook`;
      const out = await tg(env, "setWebhook", {
        url: hook, secret_token: env.WEBHOOK_SECRET,
        allowed_updates: ["message"], drop_pending_updates: false,
      });
      return Response.json({ setWebhook: out.ok, description: out.description || null });
    }

    if (url.pathname === "/webhook" && req.method === "POST") {
      if (req.headers.get("X-Telegram-Bot-Api-Secret-Token") !== env.WEBHOOK_SECRET)
        return new Response("forbidden", { status: 403 });
      const upd = await req.json().catch(() => null);
      const msg = upd && upd.message;
      if (!msg || !msg.from) return Response.json({ ok: true, ignored: "no-message" });
      if (String(msg.from.id) !== String(env.ALLOWED_USER_ID))
        return Response.json({ ok: true, ignored: "not-allowlisted" });
      let attachment = null, fileId = null, fileName = null, fileSize = null;
      for (const f of ["document", "photo", "video", "audio", "voice"]) {
        if (msg[f]) {
          const a = f === "photo" ? msg[f][msg[f].length - 1] : msg[f];
          attachment = f; fileId = a.file_id; fileName = a.file_name || null;
          fileSize = a.file_size || null;
          break;
        }
      }
      const text = msg.text || msg.caption || "";
      await env.DB.prepare(
        `INSERT OR IGNORE INTO queue(update_id,chat_id,user_id,username,text,attachment,file_id,file_name,file_size,ts)
         VALUES(?,?,?,?,?,?,?,?,?,?)`
      ).bind(upd.update_id, msg.chat.id, msg.from.id, msg.from.username || null,
             text, attachment, fileId, fileName, fileSize,
             msg.date || Math.floor(Date.now() / 1000)).run();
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
          "SELECT status_message_id FROM queue WHERE done=0 AND chat_id=? AND status_message_id IS NOT NULL AND update_id<>?"
        ).bind(msg.chat.id, upd.update_id).all();
        for (const o of olds.results || [])
          await tg(env, "deleteMessage",
            { chat_id: msg.chat.id, message_id: o.status_message_id }).catch(() => {});
      } catch (e) {}
      try {
        // Neutral wording, same as awake mode: this webhook can also fire
        // during a transition while Muse is already awake, so never claim
        // she was asleep.
        const st = await tg(env, "sendMessage", { chat_id: msg.chat.id,
          text: "⏳ پیامت رسید، دارم جواب می‌دم…" });
        const sid = st && st.result && st.result.message_id;
        if (sid) await env.DB.prepare(
          "UPDATE queue SET status_message_id=? WHERE update_id=?"
        ).bind(sid, upd.update_id).run();
      } catch (e) {}
      // File too big: tell the user right away.
      if (fileSize && fileSize > MAX_FILE) {
        await tg(env, "sendMessage", { chat_id: msg.chat.id,
          text: "فایل بالای ۲۰ مگابایته و نمی‌تونم دانلودش کنم؛ پیامت رسید ولی فایل رو کوچک‌تر بفرست." });
      }
      // Keep "typing…" alive through the wake gap (see typingLoop). Start
      // before the wake email so pulses continue during SMTP too.
      if (ctx && ctx.waitUntil)
        ctx.waitUntil(typingLoop(env, msg.chat.id, upd.update_id, 55));
      const wake = await wakeEmail(env);
      return Response.json({ ok: true, queued: true, wake });
    }

    if (url.pathname === "/test-wake" && req.method === "POST") {
      if (req.headers.get("Authorization") !== `Bearer ${env.QUEUE_SECRET}`)
        return new Response("forbidden", { status: 403 });
      await env.DB.prepare("DELETE FROM meta WHERE k='last_wake'").run();
      // Default respects the awake check (returns "awake-no-email" and sends
      // nothing while Muse is polling); ?force=1 sends a real test email.
      return Response.json({ wake: await wakeEmail(env, url.searchParams.get("force") === "1") });
    }

    if (url.pathname === "/queue" && req.method === "GET") {
      if (req.headers.get("Authorization") !== `Bearer ${env.QUEUE_SECRET}`)
        return new Response("forbidden", { status: 403 });
      // Heartbeat: an authenticated poll means Muse is awake. Refresh at
      // most every 15s to keep D1 writes low (the hook polls every few secs).
      const now = Math.floor(Date.now() / 1000);
      const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
      if (!poll || now - Number(poll.v) >= 15)
        await env.DB.prepare(
          "INSERT INTO meta(k,v) VALUES('last_poll',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
        ).bind(String(now)).run();
      const { results } = await env.DB.prepare(
        "SELECT * FROM queue WHERE done=0 ORDER BY id LIMIT 50").all();
      return Response.json({ ok: true, items: results });
    }

    if (url.pathname === "/queue/ack" && req.method === "POST") {
      if (req.headers.get("Authorization") !== `Bearer ${env.QUEUE_SECRET}`)
        return new Response("forbidden", { status: 403 });
      const body = await req.json().catch(() => ({}));
      for (const id of body.ids || [])
        await env.DB.prepare("UPDATE queue SET done=1 WHERE id=?").bind(id).run();
      return Response.json({ ok: true });
    }

    return new Response("not found", { status: 404 });
  },

  // Sleep watchdog (cron, every minute): while Muse is awake she polls
  // Telegram directly and sends heartbeats; the webhook is OFF then. If the
  // heartbeat stops (environment asleep/replaced), restore the webhook so
  // the next message queues here and the wake email fires. Pending updates
  // Telegram held meanwhile are delivered to the webhook (not dropped).
  async scheduled(event, env, ctx) {
    await ensureSchema(env);
    // Typing keeper first: while a sleep-mode message is unacked and
    // recent, pulse typing for most of this minute (the webhook's
    // waitUntil loop covers the first ~55s; this covers every minute
    // after, until ack or the 6-minute cap). Runs even if heartbeats
    // resumed — duplicate pulses with the local refresher are harmless,
    // and ack (right after the reply) stops both.
    try {
      const pending = await env.DB.prepare(
        "SELECT update_id, chat_id, ts FROM queue WHERE done=0 ORDER BY id DESC LIMIT 1"
      ).first();
      const now0 = Math.floor(Date.now() / 1000);
      if (pending && now0 - Number(pending.ts) < 360)
        await typingLoop(env, pending.chat_id, pending.update_id, 55);
    } catch (e) {}
    const now = Math.floor(Date.now() / 1000);
    const poll = await env.DB.prepare("SELECT v FROM meta WHERE k='last_poll'").first();
    if (poll && now - Number(poll.v) < SLEEP_AFTER) return; // awake, direct mode
    if (!env.WORKER_URL) return;
    const info = await tg(env, "getWebhookInfo", {});
    if (info.result && info.result.url) return; // sleep mode already armed
    await tg(env, "setWebhook", {
      url: `${env.WORKER_URL.replace(/\/$/, "")}/webhook`,
      secret_token: env.WEBHOOK_SECRET,
      allowed_updates: ["message"], drop_pending_updates: false,
    });
  },
};
