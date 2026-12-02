// Slope Walk relay (MP1–MP3)
// One Durable Object per room code. It holds the room in memory only: who is in it, the host, the current
// area package (forwarded to late joiners) and everyone's latest position. Nothing is written to storage.
//
// Protocol (JSON text frames, plus one binary frame for an area package):
//   client → server   hello {id, name, role:'host'|'guest', ver}       first message
//                     area  {name, size}  + next frame = binary package  host only
//                     s     {m, E, N, z, y, p, ...}                     my state (≈6 Hz while moving)
//                     ping  {E, N, z}                                   drop a beacon for everyone
//                     summon{E, N, z, y}                                host only: bring everyone here
//                     env   {env}   follow {on}                       host only: shared sky/rain, Follow me
//                     lock  {on}    kick {id}                           host only: lock the room, remove someone
//                     chat  {text}  emo {e}                             short message / emoji reaction
//                     hb    {}                                          keep-alive when idle
//   server → client   welcome {you, host, players, hasArea}  · roster {players}  · area {name, size, from} + binary
//                     S {p: {id: state}}  (batched ≤ 10 Hz)  · ping {from, E, N, z}  · summon {...}  · err {msg}
const MAX_PLAYERS = 40;
const MAX_TEXT = 4096;
const MAX_AREA = 8 * 1024 * 1024;
const FLUSH_MS = 100;
const IDLE_MS = 60000;
const COLORS = ['#e0a43a', '#3aa0e0', '#e8603c', '#4fd1c5', '#b07cf0', '#8ad04a', '#f06ba8', '#f2d14b', '#5b8def', '#ff9f43', '#2ecc9a', '#d9534f'];

const json = (obj, status = 200) => new Response(JSON.stringify(obj), { status, headers: { 'content-type': 'application/json', 'access-control-allow-origin': '*' } });

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === '/' || url.pathname === '/health') return json({ ok: true, service: 'slope-walk-relay' });
    const m = url.pathname.match(/^\/room\/([A-Z0-9]{4,8})$/);
    if (!m) return json({ error: 'not found' }, 404);
    if (req.headers.get('Upgrade') !== 'websocket') return json({ error: 'expected websocket' }, 426);
    const allowed = (env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
    const origin = req.headers.get('Origin') || '';
    if (allowed.length && !allowed.includes(origin)) return json({ error: 'origin not allowed' }, 403);
    return env.ROOMS.get(env.ROOMS.idFromName(m[1])).fetch(req);
  },
};

export class Room {
  constructor(state, env) {
    this.state = state;
    this.peers = new Set();          // info objects
    this.hostId = null;
    this.area = null;                // { name, size, buf, from }
    this.pending = {};               // id → latest state, flushed in batches
    this.timer = null;
    this.colorNext = 0;
    this.locked = false;
    this.known = new Set();          // ids that have been in the room (they may come back while it's locked)
    this.banned = new Set();         // ids the host removed
  }

  async fetch(req) {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    const info = { ws: server, id: null, name: '', role: 'guest', color: '#ccc', last: Date.now(), expectArea: null, lastPing: 0 };
    this.peers.add(info);
    // binary frames can arrive as a Blob (local runtime) or an ArrayBuffer (production): normalise, keep order
    let chain = Promise.resolve();
    server.addEventListener('message', e => {
      chain = chain.then(async () => {
        let d = e.data;
        if (typeof d !== 'string' && typeof d.byteLength !== 'number' && typeof d.arrayBuffer === 'function') d = await d.arrayBuffer();
        this.onMessage(info, d);
      }).catch(err => this.send(info, { t: 'err', msg: String(err.message || err) }));
    });
    const gone = () => this.leave(info);
    server.addEventListener('close', gone);
    server.addEventListener('error', gone);
    return new Response(null, { status: 101, webSocket: client });
  }

  // binary (area package) goes out as-is; anything else is JSON. (instanceof ArrayBuffer is unreliable across realms)
  send(info, obj) {
    const raw = typeof obj === 'string' || (obj && typeof obj === 'object' && typeof obj.byteLength === 'number');
    try { info.ws.send(raw ? obj : JSON.stringify(obj)); } catch (e) { /* socket closing */ }
  }
  broadcast(obj, except) {
    const s = typeof obj === 'string' ? obj : JSON.stringify(obj);
    for (const p of this.peers) if (p.id && p !== except) this.send(p, s);
  }
  roster() {
    return [...this.peers].filter(p => p.id).map(p => ({ id: p.id, name: p.name, color: p.color, host: p.id === this.hostId }));
  }
  hostOnline() { return [...this.peers].some(p => p.id && p.id === this.hostId); }

  onMessage(info, data) {
    info.last = Date.now();
    this.sweep();
    if (typeof data !== 'string') {                                   // binary = area package (host only, announced first)
      const len = data.byteLength;
      if (!info.expectArea || info.id !== this.hostId) return this.send(info, { t: 'err', msg: 'unexpected binary' });
      if (len !== info.expectArea.size || len > MAX_AREA) { info.expectArea = null; return this.send(info, { t: 'err', msg: 'area size mismatch' }); }
      this.area = { name: info.expectArea.name, size: len, buf: data, from: info.id };
      info.expectArea = null;
      for (const p of this.peers) if (p.id && p !== info) { this.send(p, { t: 'area', name: this.area.name, size: len, from: info.id }); this.send(p, data); }
      this.send(info, { t: 'area-ok', size: len });
      return;
    }
    if (data.length > MAX_TEXT) return;
    const m = JSON.parse(data);
    if (!info.id && m.t !== 'hello') return;
    switch (m.t) {
      case 'hello': {
        const id = String(m.id || '').slice(0, 32).replace(/[^\w-]/g, '');
        if (!id) return this.send(info, { t: 'err', msg: 'missing id' });
        if (this.banned.has(id)) { this.send(info, { t: 'kicked' }); return info.ws.close(4003, 'removed'); }
        const isHostBack = id === this.hostId;
        if (this.locked && !this.known.has(id) && !isHostBack) { this.send(info, { t: 'err', msg: 'This room is locked', fatal: true }); return info.ws.close(4004, 'locked'); }
        if (this.roster().length >= MAX_PLAYERS && ![...this.peers].some(p => p.id === id)) { this.send(info, { t: 'err', msg: 'Room is full', fatal: true }); return info.ws.close(4001, 'full'); }
        for (const p of this.peers) if (p !== info && p.id === id) { p.id = null; try { p.ws.close(4000, 'replaced'); } catch (e) {} }   // same player reconnecting
        info.id = id;
        info.name = String(m.name || 'Guest').replace(/[<>]/g, '').trim().slice(0, 24) || 'Guest';
        info.role = m.role === 'host' ? 'host' : 'guest';
        if (info.role === 'host') {
          if (this.hostId && this.hostId !== id && this.hostOnline()) { info.role = 'guest'; this.send(info, { t: 'err', msg: 'This room already has a host — joined as a guest' }); }
          else this.hostId = id;
        }
        info.color = (this.colorOf ||= new Map()).get(id) || COLORS[this.colorNext++ % COLORS.length];   // same colour when you come back
        this.colorOf.set(id, info.color);
        this.known.add(id);
        this.send(info, { t: 'welcome', you: id, color: info.color, host: this.hostId, hostOnline: this.hostOnline(), players: this.roster(), hasArea: !!this.area, states: this.pending, env: this.env || null, follow: this.follow || null, locked: this.locked });
        if (this.area && m.have !== `${this.area.name}:${this.area.size}`) {   // skipped if they already have this exact area
          this.send(info, { t: 'area', name: this.area.name, size: this.area.size, from: this.area.from }); this.send(info, this.area.buf); }
        this.broadcast({ t: 'roster', players: this.roster(), host: this.hostId, hostOnline: this.hostOnline() });
        return;
      }
      case 'area':
        if (info.id !== this.hostId) return this.send(info, { t: 'err', msg: 'only the host can send an area' });
        info.expectArea = { name: String(m.name || 'Area').slice(0, 80), size: +m.size | 0 };
        return;
      case 's': {
        const st = { m: String(m.m || 'walk').slice(0, 8) };
        for (const k of ['E', 'N', 'z', 'y', 'p', 'r']) if (Number.isFinite(m[k])) st[k] = m[k];
        if (m.v && typeof m.v === 'object') st.v = m.v;
        this.pending[info.id] = st;
        this.schedule();
        return;
      }
      case 'ping': {
        const now = Date.now();
        if (now - info.lastPing < 800) return;
        info.lastPing = now;
        if ([m.E, m.N, m.z].every(Number.isFinite)) this.broadcast({ t: 'ping', from: info.id, name: info.name, color: info.color, E: m.E, N: m.N, z: m.z });
        return;
      }
      case 'summon':
        if (info.id !== this.hostId) return;
        if ([m.E, m.N, m.z].every(Number.isFinite)) this.broadcast({ t: 'summon', E: m.E, N: m.N, z: m.z, y: Number.isFinite(m.y) ? m.y : 0 }, info);
        return;
      case 'env': {                                          // host's time of day / rain; kept for late joiners
        if (info.id !== this.hostId || !m.env || typeof m.env !== 'object') return;
        this.env = m.env;
        this.broadcast({ t: 'env', env: m.env }, info);
        return;
      }
      case 'follow':                                         // host: "follow me" on/off
        if (info.id !== this.hostId) return;
        this.follow = m.on ? { on: true, at: Date.now() } : null;
        this.broadcast({ t: 'follow', on: !!m.on }, info);
        return;
      case 'lock':
        if (info.id !== this.hostId) return;
        this.locked = !!m.on;
        this.broadcast({ t: 'lock', on: this.locked });
        return;
      case 'kick': {
        if (info.id !== this.hostId || !m.id || m.id === info.id) return;
        this.banned.add(String(m.id));
        for (const p of this.peers) if (p.id === m.id) { this.send(p, { t: 'kicked' }); try { p.ws.close(4003, 'removed'); } catch (e) {} this.leave(p); }
        return;
      }
      case 'chat': case 'emo': {
        const now = Date.now();
        if (now - (info.lastSay || 0) < 700) return;
        info.lastSay = now;
        if (m.t === 'chat') {
          const text = String(m.text || '').replace(/[\u0000-\u001f]/g, ' ').trim().slice(0, 140);
          if (text) this.broadcast({ t: 'chat', from: info.id, name: info.name, color: info.color, text });
        } else {
          const e = String(m.e || '');
          if (['👍', '👀', '⚠️', '❓', '👏', '😂'].includes(e)) this.broadcast({ t: 'emo', from: info.id, name: info.name, color: info.color, e });
        }
        return;
      }
      case 'hb':
        return;
    }
  }

  schedule() {
    if (this.timer) return;
    this.timer = setTimeout(() => { this.timer = null; this.flush(); }, FLUSH_MS);
  }
  flush() {
    const ids = Object.keys(this.pending);
    if (!ids.length) return;
    const out = {}; for (const id of ids) if (this.pending[id].dirty !== false) out[id] = this.pending[id];
    this.broadcast({ t: 'S', p: out });
  }
  sweep() {
    const now = Date.now();
    for (const p of this.peers) if (p.id && now - p.last > IDLE_MS) { try { p.ws.close(4002, 'idle'); } catch (e) {} this.leave(p); }
  }
  leave(info) {
    if (!this.peers.delete(info)) return;
    if (info.id) {
      delete this.pending[info.id];
      this.broadcast({ t: 'roster', players: this.roster(), host: this.hostId, hostOnline: this.hostOnline(), left: info.id });
    }
    if (!this.roster().length) { this.area = null; this.env = null; this.follow = null; this.locked = false; this.known.clear(); this.banned.clear(); this.colorOf?.clear(); this.pending = {}; this.hostId = null; this.colorNext = 0; }   // empty room: forget everything
  }
}
