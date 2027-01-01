/* Shared storage for poker rooms, with no server and no accounts.
   Every phone keeps the whole room. Changes travel over several public relays at once, and each
   record carries a version, so phones that were offline merge cleanly when they come back. */
import { schnorr, utils } from 'https://cdn.jsdelivr.net/npm/@noble/secp256k1@3.0.0/index.js';
const RELAYS = window.RELAYS || ['wss://relay.damus.io', 'wss://nos.lol', 'wss://relay.primal.net', 'wss://offchain.pub', 'wss://nostr.mom'];
const KEY = 'chips-r-';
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

/* ---- relays ----
   Public Nostr relays on the normal web port. Each phone signs with its own random key.
   Messages are encrypted with a key made from the room code, so relays only see scrambled text. */
const STORED = 30078, LIVE = 25078, enc = new TextEncoder(), dec = new TextDecoder();
const hex = b => Array.from(b, x => x.toString(16).padStart(2, '0')).join(''), unhex = h => Uint8Array.from(h.match(/../g), x => parseInt(x, 16));
const sha = async t => new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(t)));
let sk = load('chips-k' + seat); if (!/^[0-9a-f]{64}$/.test(sk || '')) { sk = hex(utils.randomSecretKey()); save('chips-k' + seat, sk) }
const pk = hex(schnorr.getPublicKey(unhex(sk)));
const keys = {}, byTag = {};
const keyOf = c => keys[c] ||= (async () => {
  const base = await crypto.subtle.importKey('raw', enc.encode(c), 'PBKDF2', false, ['deriveBits', 'deriveKey']), o = salt => ({ name: 'PBKDF2', hash: 'SHA-256', iterations: 100000, salt: enc.encode(salt) });
  const tag = 'rdpc-' + hex(new Uint8Array(await crypto.subtle.deriveBits(o('rd-poker-tag'), base, 128)));
  byTag[tag] = c;
  return { tag, key: await crypto.subtle.deriveKey(o('rd-poker-key'), base, { name: 'AES-GCM', length: 256 }, false, ['encrypt', 'decrypt']) };
})();
const pipe = async (b, s) => new Uint8Array(await new Response(new Blob([b]).stream().pipeThrough(s)).arrayBuffer());
async function seal(key, o) {
  let b = enc.encode(JSON.stringify(o)), z = 0; if (b.length > 16000 && self.CompressionStream) { b = await pipe(b, new CompressionStream('gzip')); z = 1 }
  const iv = crypto.getRandomValues(new Uint8Array(12)), x = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, b)), out = new Uint8Array(13 + x.length);
  out[0] = z; out.set(iv, 1); out.set(x, 13); let s = ''; for (let i = 0; i < out.length; i += 8192) s += String.fromCharCode(...out.subarray(i, i + 8192)); return btoa(s);
}
async function unseal(key, s) {
  const a = Uint8Array.from(atob(s), c => c.charCodeAt(0)); let b = new Uint8Array(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: a.subarray(1, 13) }, key, a.subarray(13)));
  if (a[0]) b = await pipe(b, new DecompressionStream('gzip')); return JSON.parse(dec.decode(b));
}
let stamp = 0;
async function event(kind, tags, content) {
  /* Relays keep the newest stored copy by whole seconds, so each one must be later than the last. */
  const t = Math.floor(Date.now() / 1000), at = kind === STORED ? (stamp = Math.max(t, stamp + 1)) : t;
  const id = await sha(JSON.stringify([0, pk, at, kind, tags, content]));
  return { id: hex(id), pubkey: pk, created_at: at, kind, tags, content, sig: hex(await schnorr.signAsync(id, unhex(sk))) };
}
const live = () => clients.some(x => x.up);
async function pub(c, o, keep) {
  const { tag, key } = await keyOf(c), e = JSON.stringify(['EVENT', await event(keep ? STORED : LIVE, [...(keep ? [['d', tag]] : []), ['t', tag]], await seal(key, o))]);
  clients.forEach(x => x.up && x.ws.send(e));
}
const snap = (c, wait) => { clearTimeout(timers[c]); timers[c] = setTimeout(() => { if (Object.keys(room(c).r).length) pub(c, { w: me, r: room(c).r }, true) }, wait) };
const hello = c => pub(c, { w: me, h: digest(c) });
async function attach(x, c) { const { tag } = await keyOf(c); if (!x.up) return; x.ws.send(JSON.stringify(['REQ', c, { kinds: [STORED, LIVE], '#t': [tag] }])); ask(c, 700); snap(c, 900) }
/* Something is missing here: ask the others, who answer with everything they have. */
const asks = {}, ask = (c, ms) => { asks[c] ||= setTimeout(() => { asks[c] = 0; hello(c) }, ms) };
const had = new Set();
async function hear(text) {
  if (text.length > 1e6) return; let m; try { m = JSON.parse(text) } catch { return }
  if (m[0] !== 'EVENT' || !m[2] || had.has(m[2].id)) return; const e = m[2]; if (had.size > 5000) had.clear(); had.add(e.id);
  const c = byTag[e.tags?.find?.(t => t[0] === 't')?.[1]]; if (!c || !opened.has(c)) return;
  try { const o = await unseal((await keyOf(c)).key, e.content); if (o.w === me) return; if (o.h) { if (o.h !== digest(c)) snap(c, 50 + Math.random() * 400) } else { merge(c, o.r); if (o.g && o.g !== digest(c)) ask(c, 500) } } catch {}
}
const tell = () => window.dispatchEvent(new CustomEvent('relay', { detail: live() }));
function dial(x) {
  clearTimeout(x.t); try { x.ws = new WebSocket(x.url) } catch { return }
  const ws = x.ws, late = setTimeout(() => ws.close(), 9000);
  ws.onopen = () => { clearTimeout(late); x.up = true; x.wait = 2000; opened.forEach(c => attach(x, c)); tell() };
  ws.onmessage = e => typeof e.data === 'string' && hear(e.data);
  ws.onclose = () => { clearTimeout(late); if (x.ws !== ws) return; x.up = false; tell(); x.t = setTimeout(() => dial(x), x.wait); x.wait = Math.min(x.wait * 1.6, 20000) };
}
for (const url of RELAYS) { const x = { url, up: false, wait: 2000 }; clients.push(x); dial(x) }
setInterval(() => live() && !document.hidden && opened.forEach(hello), 30000);
const wake = () => { if (document.hidden) return; clients.forEach(x => { if (!x.up && x.ws?.readyState !== 0) { x.wait = 2000; dial(x) } }); opened.forEach(hello) };
document.addEventListener('visibilitychange', wake); addEventListener('online', wake);
function openRoom(c) { if (!okCode.test(c) || opened.has(c)) return; opened.add(c); clients.forEach(x => x.up && attach(x, c)) }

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
  const x = { [k]: { v: R.top + 1, w: me, d } }; merge(c, JSON.parse(JSON.stringify(x))); pub(c, { w: me, r: x, g: digest(c) }); snap(c, 2500);
}
const doc = p => { const [c, k] = split(p), id = p.split('/').pop(); return {
  id, set: d => write(p, d), update: d => write(p, { ...(room(c).r[k]?.d || {}), ...d }), delete: () => write(p, null),
  get: async () => one(id, room(c).r[k]), acquire: async () => ({ acquired: true }) } };
const collection = col => ({ doc: id => doc(col + '/' + (id || rid())), onSnapshot: f => { const s = { col, f, on: true }; subs.push(s); setTimeout(() => s.on && f(list(col)), 0); return () => { s.on = false; subs.splice(subs.indexOf(s), 1) } } });
const db = { doc, collection }, user = { id: async () => me, isOwner: async () => false, can: async () => true };

window.claude = { use: async n => n === 'db' ? db : n === 'user' ? user : null };
window.rooms = {
  relays: RELAYS, seal, unseal, event, keyOf,
  open: openRoom, live,
  /* true: found. false: no such room. null: no connection. */
  async find(c) { openRoom(c); for (let i = 0; i < 50; i++) { if (rooms[c]?.r.g?.d) return true; await new Promise(r => setTimeout(r, 200)) } return live() ? false : null },
};

