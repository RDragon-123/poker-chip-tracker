/* Shared storage for poker rooms, with no server and no accounts.
   Every phone keeps the whole room. Changes travel over two public MQTT relays at once, and each
   record carries a version, so phones that were offline merge cleanly when they come back. */
(() => {
const RELAYS = window.RELAYS || ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
const BASE = 'rd-poker-chips/v1/', KEY = 'chips-r-';
const rid = () => Math.random().toString(36).slice(2, 10) + Date.now().toString(36);
/* ?p=2 lets a second person play from the same phone in another tab. */
const seat = new URLSearchParams(location.search).get('p') || '';
const load = k => { try { return localStorage.getItem(k) } catch { return null } };
const save = (k, v) => { try { localStorage.setItem(k, v) } catch {} };
let me = load('chips-me' + seat); if (!me) { me = 'd-' + rid(); save('chips-me' + seat, me) }

const rooms = {}, opened = new Set(), subs = [], clients = [], timers = {};
const okPath = /^(g|e\/[A-Za-z0-9-]{1,60})$/, okCode = /^[A-Z]{5}$/;
const clean = r => r && Number.isSafeInteger(r.v) && r.v > 0 && typeof r.w === 'string' && (r.d === null || typeof r.d === 'object' && !Array.isArray(r.d));
const room = c => rooms[c] ||= { r: {}, top: 0 };
const digest = c => { let n = 0, s = 0; for (const k in room(c).r) { n++; s += room(c).r[k].v } return n + ':' + s };

function merge(c, recs) {
  const R = room(c); let hit = false;
  for (const [k, x] of Object.entries(recs || {})) {
    if (!okPath.test(k) || !clean(x)) continue;
    const old = R.r[k];
    if (old && (old.v > x.v || old.v === x.v && old.w >= x.w)) continue;
    if (!old && Object.keys(R.r).length > 6000) break;
    R.r[k] = { v: x.v, w: x.w, d: x.d }; R.top = Math.max(R.top, x.v); hit = true;
  }
  if (hit) { save(KEY + c, JSON.stringify(R.r)); fire(c) }
  return hit;
}
try { for (const k of Object.keys(localStorage)) if (k.startsWith(KEY)) { const c = k.slice(KEY.length); if (okCode.test(c)) merge(c, JSON.parse(localStorage.getItem(k))) } } catch {}

/* ---- relays ---- */
const live = () => clients.some(x => x.connected);
const pub = (t, o, retain) => clients.forEach(x => x.connected && x.publish(BASE + t, JSON.stringify(o), { qos: 1, retain: !!retain }));
const snap = (c, wait) => { clearTimeout(timers[c]); timers[c] = setTimeout(() => { if (Object.keys(room(c).r).length) pub(c + '/s/' + me, { w: me, r: room(c).r }, true) }, wait) };
const hello = c => pub(c + '/h', { w: me, g: digest(c) });
function attach(x, c) { x.subscribe(BASE + c + '/#', { qos: 1 }, () => { setTimeout(() => hello(c), 1500); snap(c, 800) }) }
function hear(topic, buf) {
  const [c, kind] = topic.slice(BASE.length).split('/'); if (!opened.has(c) || buf.length > 2e6) return;
  let m; try { m = JSON.parse(buf.toString()) } catch { return }
  if (!m || m.w === me) return;
  if (kind === 'h') { if (m.g !== digest(c)) snap(c, 150 + Math.random() * 900) }
  else merge(c, m.r);
}
const tell = () => window.dispatchEvent(new CustomEvent('relay', { detail: live() }));
if (window.mqtt) for (const u of RELAYS) {
  const x = mqtt.connect(u, { clientId: 'chips-' + rid(), reconnectPeriod: 3000, connectTimeout: 9000, keepalive: 30, clean: true, resubscribe: false });
  x.on('connect', () => { opened.forEach(c => attach(x, c)); tell() });
  x.on('close', tell); x.on('error', () => {}); x.on('message', hear); clients.push(x);
}
setInterval(() => live() && !document.hidden && opened.forEach(hello), 20000);
document.addEventListener('visibilitychange', () => { if (!document.hidden) { clients.forEach(x => x.connected || x.reconnect()); opened.forEach(hello) } });
function openRoom(c) { if (!okCode.test(c) || opened.has(c)) return; opened.add(c); clients.forEach(x => x.connected && attach(x, c)) }

/* ---- the small document store the page talks to ---- */
const split = p => { const [, c, e, id] = p.split('/'); return [c, e ? 'e/' + id : 'g'] };
const one = (id, x) => ({ id, exists: !!x?.d, data: () => x?.d || undefined, metadata: { fromCache: false } });
const list = col => {
  const docs = col === 'games'
    ? Object.keys(rooms).filter(c => rooms[c].r.g?.d).map(c => one(c, rooms[c].r.g))
    : Object.entries(room(col.split('/')[1]).r).filter(([k, x]) => k !== 'g' && x.d).map(([k, x]) => one(k.slice(2), x));
  return { docs, size: docs.length, empty: !docs.length, metadata: { fromCache: false } };
};
function fire(c) { subs.forEach(s => s.on && !s.q && (s.col === 'games' || s.col === 'games/' + c + '/ev') && (s.q = true, queueMicrotask(() => { s.q = false; s.on && s.f(list(s.col)) }))) }
async function write(p, d) {
  const [c, k] = split(p), R = room(c); openRoom(c);
  const x = { [k]: { v: R.top + 1, w: me, d } }; merge(c, JSON.parse(JSON.stringify(x))); pub(c + '/l', { w: me, r: x }); snap(c, 1200);
}
const doc = p => { const [c, k] = split(p), id = p.split('/').pop(); return {
  id, set: d => write(p, d), update: d => write(p, { ...(room(c).r[k]?.d || {}), ...d }), delete: () => write(p, null),
  get: async () => one(id, room(c).r[k]), acquire: async () => ({ acquired: true }) } };
const collection = col => ({ doc: id => doc(col + '/' + (id || rid())), onSnapshot: f => { const s = { col, f, on: true }; subs.push(s); setTimeout(() => s.on && f(list(col)), 0); return () => { s.on = false; subs.splice(subs.indexOf(s), 1) } } });
const db = { doc, collection }, user = { id: async () => me, isOwner: async () => false, can: async () => true };

window.claude = { use: async n => n === 'db' ? db : n === 'user' ? user : null };
window.rooms = {
  open: openRoom, live,
  /* true: found. false: no such room. null: no connection. */
  async find(c) { openRoom(c); for (let i = 0; i < 50; i++) { if (rooms[c]?.r.g?.d) return true; await new Promise(r => setTimeout(r, 200)) } return live() ? false : null },
};
})();
