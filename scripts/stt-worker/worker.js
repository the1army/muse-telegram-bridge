// Speech-to-text worker for the Telegram bridge (owner's own account).
// POST /transcribe  header x-stt-secret, JSON {audio: base64, language}
// Audio format contract: audio is a base64 string of 16kHz mono WAV and is
// passed unchanged to AI.run. Raw bytes/arrays/data URIs/original OGG caused
// HTTP 500 on both attempts in a live install; fixed format returned HTTP
// 200 in 3.57s on the same real file.
// Uses Workers AI whisper-large-v3-turbo via the AI binding, so no
// Workers-AI-scoped API token is needed on the client side.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/health") {
      return Response.json({ ok: true, service: "muse-stt" });
    }
    if (url.pathname !== "/transcribe" || request.method !== "POST") {
      return Response.json({ ok: false }, { status: 404 });
    }
    const given = request.headers.get("x-stt-secret") || "";
    if (!env.STT_SECRET || given.length !== env.STT_SECRET.length) {
      return Response.json({ ok: false }, { status: 403 });
    }
    let diff = 0;
    for (let i = 0; i < given.length; i++) {
      diff |= given.charCodeAt(i) ^ env.STT_SECRET.charCodeAt(i);
    }
    if (diff !== 0) return Response.json({ ok: false }, { status: 403 });

    const declared = Number(request.headers.get("content-length") || 0);
    if (declared > 15 * 1024 * 1024) {
      return Response.json({ ok: false, error: "audio too large" },
                           { status: 413 });
    }
    const body = await request.json().catch(() => null);
    if (!body || typeof body.audio !== "string" || !body.audio) {
      return Response.json({ ok: false, error: "audio required" },
                           { status: 400 });
    }
    if (body.audio.length > 14 * 1024 * 1024 ||
        !/^[A-Za-z0-9+/=\s]+$/.test(body.audio)) {
      return Response.json({ ok: false, error: "audio invalid" },
                           { status: 400 });
    }
    const language = ["fa", "en", "ar"].includes(body.language)
      ? body.language : "fa";
    const t0 = Date.now();
    const result = await env.AI.run("@cf/openai/whisper-large-v3-turbo", {
      audio: body.audio,
      task: "transcribe",
      language,
      vad_filter: true,
    });
    return Response.json({
      ok: true,
      text: (result.text || "").trim(),
      model: "@cf/openai/whisper-large-v3-turbo",
      elapsed_ms: Date.now() - t0,
    });
  },
};
