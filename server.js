'use strict';
// World Conquest — server: HTTP + WebSocket (lockstep buyruq relay) + Telegram bot (long polling)
const http = require('http'), fs = require('fs'), path = require('path'), { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, TOKEN = process.env.BOT_TOKEN, PUB = process.env.PUBLIC_URL || process.env.RENDER_EXTERNAL_URL || '';

const MAPN = 9;            // xaritalar soni (client MP massivi bilan bir xil bo'lishi shart)
const HARD_MAX = 1000;     // xonadagi o'yinchilar uchun mutlaq yuqori chegara (server himoyasi)
const MAX_ROOMS = 300;
const QUICK_MS = 40000;    // Tezkor o'yin hisoblagichi
const QUICK_MAX = 16;
const EMPTY_TICK = '{"k":"t","c":[]}';

process.on('uncaughtException', e => console.error('uncaught', e));
process.on('unhandledRejection', e => console.error('unhandled', e));

// ---------- HTTP ----------
const INDEX = path.join(__dirname, 'public', 'index.html');
let cache = null, cacheM = 0;
function page() {
  try { const m = fs.statSync(INDEX).mtimeMs; if (!cache || m !== cacheM) { cache = fs.readFileSync(INDEX); cacheM = m; } } catch (e) { }
  return cache;
}
const srv = http.createServer((q, s) => {
  const u = (q.url || '/').split('?')[0];
  if (u === '/healthz') { s.writeHead(200, { 'content-type': 'text/plain' }); return s.end('ok'); }
  if (u === '/' || u === '/index.html') {
    const b = page();
    if (!b) { s.writeHead(500); return s.end('index.html topilmadi'); }
    s.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', 'x-content-type-options': 'nosniff' });
    return s.end(b);
  }
  s.writeHead(404, { 'content-type': 'text/plain' }); s.end('404');
});

// ---------- yordamchi funksiyalar ----------
const wss = new WebSocketServer({ server: srv, maxPayload: 1024 });
const rooms = new Map();
let rid = 100000;
const clean = s => String(s == null ? '' : s).replace(/[<>&"'`\\]/g, '').trim().slice(0, 14) || 'Oyinchi';
const send = (w, o) => { if (w.readyState === 1) w.send(typeof o === 'string' ? o : JSON.stringify(o)); };
const int = (v, lo, hi, d) => { v = Math.floor(+v); if (!Number.isFinite(v)) return d; return Math.max(lo, Math.min(hi, v)); };

// O'yinchi yuboradigan buyruqlar: faqat ruxsat etilgan turlar va sonli maydonlar
const OK = new Set('a city farm fac port air nuke def mil ad ship air2 nk po pa pb sp'.split(' '));
const NEEDJ = new Set('a city farm fac port air nuke def mil ad ship air2 nk sp'.split(' '));
function sane(c) {
  if (!c || typeof c !== 'object' || typeof c.t !== 'string' || !OK.has(c.t)) return null;
  const o = { t: c.t };
  if (c.j !== undefined) { const j = Math.floor(+c.j); if (!Number.isFinite(j) || j < 0 || j >= 4194304) return null; o.j = j; }
  for (const k of ['to', 'f']) if (c[k] !== undefined) { const v = Math.floor(+c[k]); if (!Number.isFinite(v) || v < 1 || v > 65535) return null; o[k] = v; }
  if (c.pc !== undefined) o.pc = int(c.pc, 1, 100, 50);
  if (c.ok !== undefined) o.ok = c.ok ? 1 : 0;
  if (NEEDJ.has(o.t) && o.j === undefined) return null;
  if ((o.t === 'po' || o.t === 'pb') && o.to === undefined) return null;
  if (o.t === 'pa' && o.f === undefined) return null;
  return o;
}

// ---------- xonalar ----------
const isOpen = r => !r.on && !r.auto && (r.max === 0 || r.pl.length < r.max);
const listMsg = () => ({ k: 'rooms', r: [...rooms.values()].filter(isOpen).slice(0, 40).map(r => ({ id: r.id, name: r.name, n: r.pl.length, max: r.max })) });
let plT = 0;
function pushList() {
  if (plT) return;
  plT = setTimeout(() => { plT = 0; const m = JSON.stringify(listMsg()); wss.clients.forEach(w => { if (!w.room) send(w, m); }); }, 250);
}
function pushRoom(r) {
  if (r.pt) return;
  r.pt = setTimeout(() => {
    r.pt = 0;
    if (r.on) return;
    const names = r.pl.map(x => x.nm), left = r.auto ? Math.max(0, r.dl - Date.now()) : 0;
    r.pl.forEach((w, i) => send(w, { k: 'room', id: r.id, name: r.name, pl: names, max: r.max, host: i === 0 && !r.auto, auto: r.auto, left }));
  }, 120);
}
function begin(r) {
  if (r.on) return;
  clearTimeout(r.at); clearTimeout(r.pt); r.pt = 0; r.on = 1; r.q = [];
  const seed = r.seed >= 0 ? r.seed : (Math.random() * 2 ** 31) | 0;
  const mp = r.mp >= 0 ? r.mp : (Math.random() * MAPN) | 0;
  const names = r.pl.map(x => x.nm);
  r.pl.forEach((w, i) => { w.idx = i; send(w, { k: 'go', seed, nb: r.nb, mp, df: r.df, pl: names, you: i }); });
  r.iv = setInterval(() => {
    const m = r.q.length ? JSON.stringify({ k: 't', c: r.q }) : EMPTY_TICK; r.q = [];
    for (const w of r.pl) if (w.room === r) { if (w.bufferedAmount > 2e6) { w.terminate(); continue; } if (w.readyState === 1) w.send(m); }
  }, 100);
  pushList();
}
function destroy(r) { clearTimeout(r.at); clearTimeout(r.pt); clearInterval(r.iv); rooms.delete(r.id); }
function join(r, w, nm) {
  if (w.room || r.on) return send(w, { k: 'err', m: 'Xonaga kirib bo\'lmaydi (o\'yin boshlangan)' });
  if ((r.max && r.pl.length >= r.max) || r.pl.length >= HARD_MAX) return send(w, { k: 'err', m: 'Xona to\'la' });
  w.nm = clean(nm); w.room = r; r.pl.push(w);
  if (r.auto && r.pl.length >= QUICK_MAX) return begin(r);
  pushRoom(r); pushList();
}
function leave(w) {
  const r = w.room; if (!r) return; w.room = null;
  if (r.on) {
    r.q.push([0, { t: 'bot', p: w.idx + 1 }]);
    if (!r.pl.some(x => x.room === r)) destroy(r);
  } else {
    r.pl = r.pl.filter(x => x !== w);
    if (!r.pl.length) destroy(r); else pushRoom(r);
  }
  pushList();
}
function newRoom(o) {
  const r = Object.assign({ id: String(rid++), pl: [], auto: 0, on: 0, q: [], seed: -1, mp: -1, df: 1, nb: 0, max: 0, name: '' }, o);
  rooms.set(r.id, r); return r;
}
function quickRoom() {
  let r = [...rooms.values()].find(r => r.auto && !r.on && r.pl.length < QUICK_MAX);
  if (!r) {
    r = newRoom({ name: 'Tezkor o\'yin', auto: 1, max: QUICK_MAX, nb: 18 + ((Math.random() * 30) | 0), df: 1 });
    r.dl = Date.now() + QUICK_MS;
    r.at = setTimeout(() => begin(r), QUICK_MS);   // 40 soniyadan so'ng: mavjud o'yinchilar + botlar bilan
  }
  return r;
}

// ---------- ulanishlar ----------
wss.on('connection', w => {
  w.alive = true; w.tok = 40; w.tt = Date.now();
  w.on('pong', () => { w.alive = true; });
  w.on('error', () => { });
  w.on('message', d => {
    const now = Date.now();                       // token bucket: ~30 xabar/s
    w.tok = Math.min(40, w.tok + (now - w.tt) * 0.03); w.tt = now;
    if (--w.tok < 0) { if (w.tok < -60) w.terminate(); return; }
    let m; try { m = JSON.parse(d); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    switch (m.k) {
      case 'p': return send(w, '{"k":"pong"}');
      case 'list': return send(w, listMsg());
      case 'create': {
        if (w.room) return;
        if (rooms.size >= MAX_ROOMS) return send(w, { k: 'err', m: 'Serverda xonalar ko\'p, birozdan so\'ng urinib ko\'ring' });
        let max = int(m.max, 0, HARD_MAX, 0); if (max === 1) max = 2;     // 0 = cheklovsiz
        const nm = clean(m.nm);
        const sd = m.seed === undefined || m.seed === null || m.seed === '' ? -1 : int(m.seed, 0, 2 ** 31 - 1, -1);
        const r = newRoom({ name: nm + ' xonasi', max, nb: int(m.nb, 0, 500, 0), mp: int(m.mp, -1, MAPN - 1, -1), df: int(m.df, 0, 2, 1), seed: sd });
        return join(r, w, nm);
      }
      case 'quick': if (!w.room) join(quickRoom(), w, m.nm); return;
      case 'join': {
        if (w.room) return;
        const r = rooms.get(String(m.id));
        if (!r || r.auto) return send(w, { k: 'err', m: 'Xona topilmadi' });
        return join(r, w, m.nm);
      }
      case 'start': { const r = w.room; if (r && !r.on && !r.auto && r.pl[0] === w) begin(r); return; }   // faqat xona egasi
      case 'leave': return leave(w);
      case 'c': {
        const r = w.room; if (!r || !r.on) return;
        const c = sane(m.c); if (c && r.q.length < 4000) r.q.push([w.idx + 1, c]);
        return;
      }
    }
  });
  w.on('close', () => leave(w));
});
setInterval(() => wss.clients.forEach(w => { if (!w.alive) return w.terminate(); w.alive = false; try { w.ping(); } catch (e) { } }), 25000).unref();

srv.listen(PORT, () => console.log('Server :' + PORT));
module.exports = { srv, wss, rooms, sane };

// ---------- Telegram bot (long polling) ----------
async function api(m, b) { try { return await (await fetch(`https://api.telegram.org/bot${TOKEN}/${m}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(b || {}) })).json(); } catch (e) { return {}; } }
async function poll() {
  await api('deleteWebhook');
  if (PUB) await api('setChatMenuButton', { menu_button: { type: 'web_app', text: '🎮 O‘ynash', web_app: { url: PUB } } });
  let off = 0;
  for (; ;) {
    const r = await api('getUpdates', { offset: off, timeout: 50 });
    for (const u of r.result || []) {
      off = u.update_id + 1; const m = u.message;
      if (m && m.chat) api('sendMessage', { chat_id: m.chat.id, text: '🌍 World Conquest\n\nDavlatingni boshqar, tinchlik tuz yoki urush qil. Do‘stlaring bilan Multiplayer’da o‘yna!', reply_markup: { inline_keyboard: [[{ text: '🎮 O‘ynash', web_app: { url: PUB } }]] } });
    }
    if (!r.ok) await new Promise(x => setTimeout(x, 3000));
  }
}
if (TOKEN && PUB) poll(); else console.log('BOT_TOKEN yoki PUBLIC_URL yo\'q: bot o\'chiq, faqat web-server ishlaydi');
if (PUB) setInterval(() => fetch(PUB + '/healthz').catch(() => { }), 600000).unref();
