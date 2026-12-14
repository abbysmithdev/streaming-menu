// Daily refresh for Streaming Watch.
// Pulls each service's subscription catalog from TMDB (watch-provider data comes from JustWatch),
// remembers the first day each title was seen on each service, and writes:
//   data/new.json          -> small file the page loads first (new arrivals, new episodes, fresh releases, recently left)
//   data/svc/<slug>.json   -> full catalog per service, loaded when you browse
//
// Env: TMDB_API_KEY (v3 key) or TMDB_READ_TOKEN (v4 read token). Optional: REGION (default US),
//      TODAY (YYYY-MM-DD override for testing), TMDB_BASE, OUT_DIR, CONCURRENCY.

import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const BASE = process.env.TMDB_BASE || 'https://api.themoviedb.org/3';
const KEY = process.env.TMDB_API_KEY || '';
const TOKEN = process.env.TMDB_READ_TOKEN || '';
const REGION = process.env.REGION || 'US';
const OUT = process.env.OUT_DIR || path.join(HERE, '..', 'data');
const CONC = Number(process.env.CONCURRENCY || 8);

const ADDED_WINDOW = 45;   // days of "just added" kept in new.json
const FRESH_WINDOW = 60;   // days back for "fresh releases"
const EP_WINDOW = 14;      // days back for "new episodes"
const LEFT_WINDOW = 45;    // days a departed title stays in "recently left"
const FLICKER = 14;        // a title that comes back within this many days keeps its original first-seen date
const DROP_GUARD = 0.7;    // if a catalog shrinks below 70% of last run, assume a bad fetch and keep the old file

if (!KEY && !TOKEN) { console.error('Set TMDB_API_KEY or TMDB_READ_TOKEN'); process.exit(1); }

// ---- dates (date-only strings, day arithmetic in UTC so time zones never shift a day)
const localToday = () => { const d = new Date(); return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`; };
const TODAY = process.env.TODAY || localToday();
const dayNum = s => Math.floor(Date.UTC(+s.slice(0, 4), +s.slice(5, 7) - 1, +s.slice(8, 10)) / 864e5);
const iso = n => new Date(n * 864e5).toISOString().slice(0, 10);
const T = dayNum(TODAY);
const ago = s => (s ? T - dayNum(s) : Infinity);

// ---- HTTP with retries and a concurrency cap
const sleep = ms => new Promise(r => setTimeout(r, ms));
let calls = 0;
async function api(p, params = {}) {
  const u = new URL(BASE + p);
  for (const [k, v] of Object.entries(params)) u.searchParams.set(k, String(v));
  if (KEY) u.searchParams.set('api_key', KEY);
  const headers = { accept: 'application/json' };
  if (TOKEN) headers.authorization = 'Bearer ' + TOKEN;
  for (let a = 0; ; a++) {
    let r;
    try { r = await fetch(u, { headers }); calls++; }
    catch (e) { if (a >= 5) throw e; await sleep(1000 * 2 ** a); continue; }
    if (r.ok) return r.json();
    if ((r.status === 429 || r.status >= 500) && a < 5) { await sleep(1000 * 2 ** a); continue; }
    throw new Error(`TMDB ${r.status} on ${u.pathname}`);
  }
}
function pool(n) {
  let active = 0; const q = [];
  const next = () => {
    if (active >= n || !q.length) return;
    active++; const { fn, res, rej } = q.shift();
    fn().then(res, rej).finally(() => { active--; next(); });
  };
  return fn => new Promise((res, rej) => { q.push({ fn, res, rej }); next(); });
}
const limit = pool(CONC);
const get = (p, params) => limit(() => api(p, params));

// ---- crawl one discover query completely (TMDB caps at 500 pages / 10,000 results, so split by date when bigger)
const DATE_KEYS = { movie: ['primary_release_date.gte', 'primary_release_date.lte'], tv: ['first_air_date.gte', 'first_air_date.lte'] };
async function crawl(type, ids, extra = {}) {
  const base = { with_watch_providers: ids.join('|'), watch_region: REGION, include_adult: 'false', sort_by: 'popularity.desc', language: 'en-US', ...extra };
  const out = new Map();
  const add = res => { for (const r of res.results || []) out.set(r.id, r); };
  const first = async params => { const r = await get(`/discover/${type}`, { ...params, page: 1 }); add(r); return r; };
  const rest = async (params, pages) => {
    const jobs = [];
    for (let p = 2; p <= Math.min(pages, 500); p++) jobs.push(get(`/discover/${type}`, { ...params, page: p }).then(add));
    await Promise.all(jobs);
  };
  const top = await first(base);
  if (top.total_results <= 10000) { await rest(base, top.total_pages); return out; }
  const [gk, lk] = DATE_KEYS[type];
  const split = async (from, to) => {
    const params = { ...base, [gk]: iso(from), [lk]: iso(to) };
    const r = await first(params);
    if (r.total_results <= 10000 || to <= from) return rest(params, r.total_pages);
    const mid = Math.floor((from + to) / 2);
    await Promise.all([split(from, mid), split(mid + 1, to)]);
  };
  await split(dayNum('1870-01-01'), T + 730);
  return out;
}

// ---- compact record
const slim = (type, r) => {
  let o = (r.overview || '').trim();
  if (o.length > 300) o = o.slice(0, 297).replace(/\s+\S*$/, '') + '…';
  return {
    id: r.id, t: type === 'movie' ? 'm' : 't',
    n: r.title || r.name || 'Untitled',
    d: r.release_date || r.first_air_date || '',
    p: r.poster_path || '',
    r: Math.round((r.vote_average || 0) * 10) / 10,
    v: r.vote_count || 0,
    g: r.genre_ids || [],
    pop: Math.round(r.popularity || 0),
    o
  };
};
const key = i => i.t + i.id;

// ---- files
async function readJSON(f) { try { return JSON.parse(await fs.readFile(f, 'utf8')); } catch { return null; } }
// one record per line keeps git diffs readable
async function writeJSON(f, obj, listKeys) {
  const parts = Object.entries(obj).map(([k, v]) =>
    listKeys.includes(k) ? `${JSON.stringify(k)}:[\n${v.map(x => JSON.stringify(x)).join(',\n')}\n]` : `${JSON.stringify(k)}:${JSON.stringify(v)}`);
  await fs.mkdir(path.dirname(f), { recursive: true });
  await fs.writeFile(f, `{${parts.join(',\n')}}\n`);
}

// ---- main
const services = JSON.parse(await fs.readFile(path.join(HERE, 'services.json'), 'utf8'));
const provList = new Map();
for (const t of ['movie', 'tv']) {
  const r = await get(`/watch/providers/${t}`, { watch_region: REGION, language: 'en-US' });
  for (const p of r.results || []) provList.set(p.provider_id, p.provider_name);
}
const genres = {};
for (const t of ['movie', 'tv']) {
  const r = await get(`/genre/${t}/list`, { language: 'en-US' });
  for (const g of r.genres || []) genres[g.id] = g.name;
}

const summary = [];
const combined = { added: new Map(), episodes: new Map(), fresh: new Map(), left: new Map() };
const merge = (map, item, slug, extra = {}) => {
  const k = key(item);
  const cur = map.get(k);
  if (cur) { if (!cur.s.includes(slug)) cur.s.push(slug); for (const [a, b] of Object.entries(extra)) if ((b || '') > (cur[a] || '')) cur[a] = b; }
  else map.set(k, { ...item, ...extra, s: [slug] });
};

for (const svc of services) {
  const file = path.join(OUT, 'svc', `${svc.slug}.json`);
  const prev = await readJSON(file);
  // use listed ids that TMDB still has, plus any provider whose name matches (skipping add-on channels)
  const res = (svc.match || []).map(m => new RegExp(m, 'i'));
  const named = [...provList].filter(([, name]) => !/channel/i.test(name) && res.some(re => re.test(name))).map(([id]) => id);
  const ids = [...new Set([...(svc.ids || []).filter(id => provList.has(id)), ...named])];
  const label = ids.map(id => `${id} "${provList.get(id)}"`).join(', ');
  let data = prev, stale = false, note = '';
  try {
    if (!ids.length) throw new Error('no matching TMDB provider found');
    console.log(`${svc.name}: provider ${label}`);
    const [movies, tv, eps] = await Promise.all([
      crawl('movie', ids), crawl('tv', ids),
      crawl('tv', ids, { 'air_date.gte': iso(T - EP_WINDOW), 'air_date.lte': TODAY })
    ]);
    const current = [...[...movies.values()].map(r => slim('movie', r)), ...[...tv.values()].map(r => slim('tv', r))];
    if (prev && current.length < prev.items.length * DROP_GUARD) throw new Error(`only ${current.length} titles vs ${prev.items.length} last run, keeping old data`);

    const baseline = !prev;
    const prevMap = new Map((prev?.items || []).map(i => [key(i), i]));
    const goneMap = new Map((prev?.gone || []).map(i => [key(i), i]));
    const items = current.map(i => {
      const k = key(i);
      let f;
      if (prevMap.has(k)) f = prevMap.get(k).f;
      else if (goneMap.has(k) && ago(goneMap.get(k).left) <= FLICKER) f = goneMap.get(k).f;
      else f = baseline ? null : TODAY;
      return { ...i, f };
    }).sort((a, b) => b.pop - a.pop || a.id - b.id);
    const curKeys = new Set(items.map(key));
    const gone = [
      ...(prev?.items || []).filter(i => !curKeys.has(key(i))).map(i => ({ ...i, left: TODAY })),
      ...(prev?.gone || []).filter(i => !curKeys.has(key(i)) && ago(i.left) <= LEFT_WINDOW)
    ];
    data = {
      slug: svc.slug, updated: TODAY, region: REGION, tracking_since: prev?.tracking_since || TODAY,
      providers: ids, epKeys: [...eps.keys()].map(id => 't' + id), items, gone
    };
    await writeJSON(file, data, ['items', 'gone']);
  } catch (e) {
    stale = true; note = e.message;
    console.warn(`${svc.name}: ${e.message}`);
  }
  if (!data) { summary.push({ slug: svc.slug, name: svc.name, color: svc.color, missing: true, note }); continue; }

  const epSet = new Set(data.epKeys || []);
  for (const i of data.items) {
    if (i.f && ago(i.f) <= ADDED_WINDOW) merge(combined.added, i, svc.slug, { f: i.f });
    if (epSet.has(key(i))) merge(combined.episodes, i, svc.slug);
    if (i.d && ago(i.d) >= 0 && ago(i.d) <= FRESH_WINDOW) merge(combined.fresh, i, svc.slug);
  }
  for (const i of data.gone) merge(combined.left, i, svc.slug, { left: i.left });
  summary.push({
    slug: svc.slug, name: svc.name, color: svc.color, updated: data.updated, tracking_since: data.tracking_since,
    stale, note, total: data.items.length,
    movies: data.items.filter(i => i.t === 'm').length, tv: data.items.filter(i => i.t === 't').length,
    added7: data.items.filter(i => i.f && ago(i.f) <= 7).length,
    added30: data.items.filter(i => i.f && ago(i.f) <= 30).length
  });
}

const byPop = (a, b) => b.pop - a.pop;
await writeJSON(path.join(OUT, 'new.json'), {
  updated: TODAY, region: REGION, windows: { added: ADDED_WINDOW, fresh: FRESH_WINDOW, episodes: EP_WINDOW, left: LEFT_WINDOW },
  services: summary, genres,
  added: [...combined.added.values()].sort((a, b) => (b.f > a.f) - (b.f < a.f) || byPop(a, b)),
  episodes: [...combined.episodes.values()].sort(byPop),
  fresh: [...combined.fresh.values()].sort((a, b) => (b.d > a.d) - (b.d < a.d) || byPop(a, b)),
  left: [...combined.left.values()].sort((a, b) => (b.left > a.left) - (b.left < a.left) || byPop(a, b))
}, ['services', 'added', 'episodes', 'fresh', 'left']);

console.log(`Done ${TODAY}: ${calls} API calls. ` + summary.map(s => `${s.name} ${s.total ?? 0}${s.stale ? ' (stale)' : ''}`).join(', '));
if (summary.every(s => s.stale || s.missing)) process.exit(1);
