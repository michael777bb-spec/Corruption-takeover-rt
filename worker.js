// Cloudflare Worker + Durable Object: настоящий реалтайм по WebSocket.
// Каждая комната = один Durable Object (класс Room). Профиль (необязательно) хранится в KV.
import { DurableObject } from "cloudflare:workers";
import page from "./index.html"; // страница игры лежит рядом и вшивается в воркер (текстовый модуль)

const json = (d, s = 200) =>
  new Response(JSON.stringify(d), { status: s, headers: { "content-type": "application/json" } });

const ROOM_TTL_MS = 15 * 60 * 1000; // пустая комната удаляется через 15 минут
const MAX_PLAYERS = 4;
const FATE_IDS = ["arm", "eye", "halo", "twin", "wings", "heart", "nth", "legs"]; // карточки Take Your Fate (nth — Nowhere To Hide)
const ACC_IDS = ["radar", "cap", "prop", "helmet", "mag", "grip", "watch", "batt", "spring", "cleat", "skate", "turbo", "kit", "piggy", "shield", "jet"]; // аксессуары магазина (4 слота × 4)
const MAX_CHAR = 5; // персонажи 0…5 (5 — Колди)
const LETTERS = "ABCDEFGHJKLMNPQRSTUVWXYZ";

const clampInt = (v, lo, hi) => Math.max(lo, Math.min(hi, Math.floor(Number(v) || 0)));
const cleanName = (s) => String(s || "Игрок").replace(/[<>&"]/g, "").slice(0, 16) || "Игрок";
const cleanId = (s) => String(s || "").replace(/[^a-zA-Z0-9]/g, "").slice(0, 24);
const genCode = () => Array.from({ length: 4 }, () => LETTERS[Math.floor(Math.random() * LETTERS.length)]).join("");
const readBody = async (req) => { try { return await req.json(); } catch { return {}; } };

/* ===================== КОМНАТА ===================== */
export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.meta = null;
    ctx.blockConcurrencyWhile(async () => { this.meta = (await ctx.storage.get("meta")) || null; });
  }

  // игроки хранятся во вложениях WebSocket-соединений (переживают «сон» объекта)
  players() {
    const list = [];
    for (const ws of this.ctx.getWebSockets()) {
      const p = ws.deserializeAttachment();
      if (p && p.id) list.push(p);
    }
    return list.sort((a, b) => a.joined - b.joined);
  }

  snapshot() {
    const players = this.players();
    const meta = { ...this.meta };
    if (players.length && !players.some((p) => p.id === meta.host)) meta.host = players[0].id;
    return JSON.stringify({ t: "state", meta, players });
  }

  broadcast() {
    const s = this.snapshot();
    for (const ws of this.ctx.getWebSockets()) { try { ws.send(s); } catch {} }
  }

  async fetch(req) {
    const url = new URL(req.url);

    if (url.pathname === "/create") {
      if (this.meta) return json({ error: "exists" }, 409);
      const b = await readBody(req);
      this.meta = { host: cleanId(b.id), level: 0, state: "lobby", seed: 0, mode: 0, imp: "", esc: 0 };
      await this.ctx.storage.put("meta", this.meta);
      await this.ctx.storage.setAlarm(Date.now() + ROOM_TTL_MS);
      return json({ ok: true });
    }

    if (url.pathname === "/join") {
      if (!this.meta) return json({ error: "no room" }, 404);
      const b = await readBody(req);
      const id = cleanId(b.id);
      const ps = this.players();
      if (!ps.some((p) => p.id === id) && ps.length >= MAX_PLAYERS) return json({ error: "full" }, 409);
      return json({ ok: true });
    }

    if (url.pathname === "/ws") {
      if (req.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
      if (!this.meta) return json({ error: "no room" }, 404);
      const id = cleanId(url.searchParams.get("id"));
      if (!id) return json({ error: "id" }, 400);
      const ps = this.players();
      if (!ps.some((p) => p.id === id) && ps.length >= MAX_PLAYERS) return json({ error: "full" }, 409);
      // старое соединение того же игрока закрываем
      for (const ws of this.ctx.getWebSockets()) {
        const p = ws.deserializeAttachment();
        if (p && p.id === id) { try { ws.close(1000, "replaced"); } catch {} }
      }
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({
        id,
        name: cleanName(url.searchParams.get("name")),
        char: clampInt(url.searchParams.get("char"), 0, MAX_CHAR),
        joined: Date.now(),
      });
      await this.ctx.storage.deleteAlarm();
      this.broadcast();
      return new Response(null, { status: 101, webSocket: client });
    }
    return json({ error: "not found" }, 404);
  }

  async webSocketMessage(ws, raw) {
    let b;
    try { b = JSON.parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw)); } catch { return; }
    const me = ws.deserializeAttachment();
    if (!me || !b) return;

    if (b.t === "leave") { try { ws.close(1000, "leave"); } catch {} return; }
    if (b.t === "ping") { try { ws.send('{"t":"pong"}'); } catch {} return; }
    if (b.t !== "set") return;

    if (b.action === "meta") {
      const ps = this.players();
      const hostAlive = ps.some((p) => p.id === this.meta.host);
      if (this.meta.host !== me.id && hostAlive) return; // не хост
      this.meta.host = me.id;
      if (b.level !== undefined) this.meta.level = clampInt(b.level, 0, 3);
      if (b.state === "playing" || b.state === "lobby") this.meta.state = b.state;
      if (b.seed) this.meta.seed = clampInt(b.seed, 1, 2147483647);
      if (b.mode !== undefined) this.meta.mode = clampInt(b.mode, 0, 5); // 0 обычный · 1 вирусы · 2 импостер · 3 связка · 4 форсаж · 5 хаос
      if (b.imp !== undefined) this.meta.imp = cleanId(b.imp) || "";
      if (b.esc !== undefined) this.meta.esc = clampInt(b.esc, 0, 7); // уровень побега овнера для всех: 1 этапы · 2 NaN_Run · 4 Corruption Rampage
      if (b.fc !== undefined) this.meta.fc = clampInt(b.fc, 0, 255); // карточки судьбы овнера: его проклятия мира действуют на всех в забеге
      if (b.roll && typeof b.roll === "object") { // рулетка режима: хост крутит, все в комнате видят ту же анимацию и результат
        const pool = Array.isArray(b.roll.pool) ? [...new Set(b.roll.pool.slice(0, 6).map((x) => clampInt(x, 0, 5)))] : [];
        const pick = clampInt(b.roll.pick, 0, 5);
        if (pool.includes(pick)) this.meta.roll = { id: clampInt(b.roll.id, 1, 2147483647), pick, pool };
      }
      if (b.vote && typeof b.vote === "object") { // голосование за режим: хост открывает (13 с), игроки голосуют полем vote у себя
        const pool = Array.isArray(b.vote.pool) ? [...new Set(b.vote.pool.slice(0, 6).map((x) => clampInt(x, 0, 5)))] : [];
        if (pool.length) this.meta.vote = { id: clampInt(b.vote.id, 1, 2147483647), pool };
      }
      await this.ctx.storage.put("meta", this.meta);
      this.broadcast();
      return;
    }

    // обновление своего игрока
    const p = { ...me, name: cleanName(b.name ?? me.name), char: clampInt(b.char ?? me.char, 0, MAX_CHAR) };
    if (b.ms !== undefined) p.ms = clampInt(b.ms, -1, 3);
    if (b.sk !== undefined) p.sk = clampInt(b.sk, 0, 9);
    if (b.lv !== undefined) p.lv = clampInt(b.lv, 1, 999);
    if (b.ft !== undefined) p.ft = clampInt(b.ft, 0, 255); // карточки Take Your Fate (битовая маска внешности)
    if (b.ac !== undefined) p.ac = clampInt(b.ac, 0, 65535); // надетые аксессуары — маска битов (по одному на слот)
    if (b.vote && typeof b.vote === "object") p.vote = { id: clampInt(b.vote.id, 1, 2147483647), m: clampInt(b.vote.m, 0, 5) }; // голос за режим
    if (b.x !== undefined) {
      p.x = clampInt(b.x, 0, 100000);
      p.y = clampInt(b.y, 0, 1000);
      p.alive = !!b.alive;
      p.finished = !!b.finished;
      p.hp = clampInt(b.hp ?? 100, 0, 100);
      if (b.sd !== undefined) p.sd = clampInt(b.sd, 0, 2147483647); // какой забег (зерно) и сложность — чтобы из лобби можно было следить
      if (b.rd !== undefined) p.rd = clampInt(b.rd, 0, 3);
      if (b.pz && typeof b.pz === "object") p.pz = { to: cleanId(b.pz.to), n: clampInt(b.pz.n, 0, 9e15) };
      if (b.kill && typeof b.kill === "object") p.kill = { to: cleanId(b.kill.to), n: clampInt(b.kill.n, 0, 9e15) };
      // общая волна коррупции: ведущий раздаёт её положение, скорость, рывок и таймеры замедления/заморозки
      if (b.w !== undefined) {
        p.w = clampInt(b.w, -100000, 1000000); p.wv = clampInt(b.wv, -50000, 50000); p.wl = clampInt(b.wl, 0, 2);
        p.wsl = clampInt(b.wsl, 0, 600); p.wfz = clampInt(b.wfz, 0, 600);
      } else { delete p.w; delete p.wv; delete p.wl; delete p.wsl; delete p.wfz; }
      // отброс / замедление / заморозка волны от способностей игрока (применяет ведущий)
      if (b.wp && typeof b.wp === "object") p.wp = { d: clampInt(b.wp.d, 0, 5000), sl: clampInt(b.wp.sl, 0, 600), fz: clampInt(b.wp.fz, 0, 600), n: clampInt(b.wp.n, 0, 9e15) };
    } else {
      delete p.x; delete p.y; delete p.alive; delete p.finished; delete p.hp; delete p.pz; delete p.kill;
      delete p.w; delete p.wv; delete p.wl; delete p.wsl; delete p.wfz; delete p.wp; delete p.sd; delete p.rd;
    }
    ws.serializeAttachment(p);
    this.broadcast();
  }

  async webSocketClose(ws) { await this.afterLeave(ws); }
  async webSocketError(ws) { await this.afterLeave(ws); }

  async afterLeave(ws) {
    try { ws.close(); } catch {}
    this.broadcast();
    if (this.ctx.getWebSockets().length === 0) await this.ctx.storage.setAlarm(Date.now() + ROOM_TTL_MS);
  }

  // пустая комната через 15 минут удаляется целиком
  async alarm() {
    if (this.ctx.getWebSockets().length === 0) { await this.ctx.storage.deleteAll(); this.meta = null; }
  }
}

/* ===================== ВОРКЕР ===================== */
const roomStub = (env, code) => env.ROOM.get(env.ROOM.idFromName(code));

const CORS = { "access-control-allow-origin": "*", "access-control-allow-methods": "GET,POST,PUT,OPTIONS", "access-control-allow-headers": "content-type" };

export default {
  async fetch(req, env) {
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });
    const res = await this.handle(req, env);
    if (res.status === 101) return res;
    const out = new Response(res.body, res);
    for (const [k, v] of Object.entries(CORS)) out.headers.set(k, v);
    return out;
  },

  async handle(req, env) {
    const url = new URL(req.url);
    const path = url.pathname;
    if (!path.startsWith("/api/")) {
      return new Response(page, { headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-cache" } });
    }

    try {
      // ---------- ПРОФИЛЬ (KV необязателен) ----------
      if (path === "/api/profile") {
        if (!env.KV) return req.method === "GET" ? json({ profile: null }) : json({ ok: true });
        if (req.method === "GET") {
          const id = cleanId(url.searchParams.get("id"));
          if (!id) return json({ error: "id" }, 400);
          return json({ profile: await env.KV.get(`user:${id}`, "json") });
        }
        if (req.method === "PUT") {
          const b = await readBody(req);
          const id = cleanId(b.id);
          if (!id || !b.profile) return json({ error: "bad" }, 400);
          const owned = [...new Set([0, ...(b.profile.owned || [])].filter((i) => Number.isInteger(i) && i >= 0 && i <= MAX_CHAR))];
          const profile = {
            xp: clampInt(b.profile.xp, 0, 1e9),
            money: clampInt(b.profile.money, 0, 1e9),
            owned,
            sel: owned.includes(b.profile.sel) ? b.profile.sel : 0,
            wins: clampInt(b.profile.wins, 0, 1e6),
            cx: {},
            skins: {},
            skinSel: {},
            msSel: {}, // надетый майлстоун-скин персонажа: -1 обычный скин, 0..3 — M1..M4
            // Take Your Fate: выбранные карточки (навсегда) и сколько окон уже пройдено
            fate: [...new Set((Array.isArray(b.profile.fate) ? b.profile.fate : []).filter((f) => FATE_IDS.includes(f)))].slice(0, 8),
            fateT: clampInt(b.profile.fateT, 0, 8),
            // аксессуары: купленные (acO) и надетые (acE) — по одному на слот: голова, руки, ноги, спина
            acO: [...new Set((Array.isArray(b.profile.acO) ? b.profile.acO : []).filter((a) => ACC_IDS.includes(a)))],
            acE: [],
          };
          profile.acE = [...new Set((Array.isArray(b.profile.acE) ? b.profile.acE : []).filter((a) => profile.acO.includes(a)))];
          for (let i = 0; i <= MAX_CHAR; i++) {
            profile.cx[i] = clampInt((b.profile.cx || {})[i], 0, 1e9);
            profile.skins[i] = [...new Set(((b.profile.skins || {})[i] || []).filter((k) => Number.isInteger(k) && k >= 1 && k <= 9))];
            profile.skinSel[i] = clampInt((b.profile.skinSel || {})[i], 0, 9);
            { const v = (b.profile.msSel || {})[i]; if (Number.isInteger(v) && v >= -1 && v <= 3) profile.msSel[i] = v; }
          }
          await env.KV.put(`user:${id}`, JSON.stringify(profile));
          return json({ ok: true });
        }
      }

      // ---------- СОЗДАНИЕ КОМНАТЫ ----------
      if (path === "/api/room" && req.method === "POST") {
        const b = await readBody(req);
        const id = cleanId(b.id);
        if (!id) return json({ error: "id" }, 400);
        for (let i = 0; i < 8; i++) {
          const code = genCode();
          const r = await roomStub(env, code).fetch("https://room/create", { method: "POST", body: JSON.stringify({ id }) });
          if (r.ok) return json({ code, ws: true });
        }
        return json({ error: "busy" }, 503);
      }

      // ---------- /api/room/CODE/(join|ws) ----------
      const m = path.match(/^\/api\/room\/([A-Za-z]{4})\/(join|ws)$/);
      if (m) {
        const stub = roomStub(env, m[1].toUpperCase());
        if (m[2] === "join" && req.method === "POST") {
          const b = await readBody(req);
          const jr = await stub.fetch("https://room/join", { method: "POST", body: JSON.stringify({ id: b.id }) });
          if (!jr.ok) return jr;
          return json({ ok: true, ws: true });
        }
        if (m[2] === "ws") return stub.fetch(new Request("https://room/ws" + url.search, req));
      }

      return json({ error: "not found" }, 404);
    } catch (e) {
      return json({ error: String(e) }, 500);
    }
  },
};
