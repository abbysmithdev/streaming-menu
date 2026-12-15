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
const DROP_GUARD = 0.7;
const PER_SVC = { added: 400, episodes: 200, fresh: 200, left: 200 }; // most any one service puts in new.json, so huge free services don't swamp it    // if a catalog shrinks below 70% of last run, assume a bad fetch and keep the old file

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
const short = s => (s || '').trim(); // full description; the page shows 4 lines with Show more
const slim = (type, r) => {
  const o = short(r.overview);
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

// ---- TVmaze, for services TMDB/JustWatch don't track (Dropout). Free, no key, about 20 calls per 10 seconds.
const TVM = process.env.TVMAZE_BASE || 'https://api.tvmaze.com';
const TVM_GAP = Number(process.env.TVMAZE_DELAY ?? 550);
let tvmLast = 0;
async function tvm(p) { // always awaited one at a time
  const wait = tvmLast + TVM_GAP - Date.now();
  if (wait > 0) await sleep(wait);
  for (let a = 0; ; a++) {
    tvmLast = Date.now();
    let r;
    try { r = await fetch(TVM + p, { headers: { accept: 'application/json', 'user-agent': 'streaming-watch daily refresh (GitHub Actions)' } }); calls++; }
    catch (e) { if (a >= 5) throw e; await sleep(2000 * 2 ** a); continue; }
    if (r.status === 404) return null;
    if (r.ok) return r.json();
    if ((r.status === 429 || r.status >= 500) && a < 5) { await sleep(2000 * 2 ** a); continue; }
    throw new Error(`TVmaze ${r.status} on ${p}`);
  }
}
// TVmaze genres and show types mapped onto TMDB's TV genre ids so the page's genre filter works
const TVM_GENRE = { Comedy: 35, Drama: 18, Action: 10759, Adventure: 10759, Fantasy: 10765, 'Science-Fiction': 10765, Supernatural: 10765, Crime: 80, Mystery: 9648, Family: 10751, Children: 10762, Anime: 16 };
const TVM_TYPE = { 'Game Show': 10764, Reality: 10764, 'Talk Show': 10767, Animation: 16, Documentary: 99 };
const unhtml = s => (s || '').replace(/<[^>]+>/g, '').replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&#0?39;/g, "'").replace(/&nbsp;/g, ' ');
const tvmSlim = s => ({
  id: s.id, t: 'v', n: s.name || 'Untitled', d: s.premiered || '',
  p: s.image?.medium || '', r: Math.round((s.rating?.average || 0) * 10) / 10, v: 0,
  g: [...new Set([...(s.genres || []).map(x => TVM_GENRE[x]), TVM_TYPE[s.type]].filter(Boolean))],
  pop: s.weight || 0, o: short(unhtml(s.summary)), u: s.url || '', im: s.externals?.imdb || ''
});
async function tvmazeCatalog(svc, prev) {
  const want = s => s?.webChannel && (s.webChannel.id === svc.webChannelId || (s.webChannel.name || '').toLowerCase() === svc.name.toLowerCase());
  const shows = new Map();
  const meta = prev?.tvmaze || {};
  // full scan of TVmaze's show index once a week; other days only scan new show ids and re-check known shows
  const full = !meta.scanned || ago(meta.scanned) >= 7;
  let maxId = meta.maxId || 0;
  for (let page = full ? 0 : Math.floor(maxId / 250); ; page++) {
    const list = await tvm(`/shows?page=${page}`);
    if (!list || !list.length) break;
    for (const s of list) { maxId = Math.max(maxId, s.id); if (want(s)) shows.set(s.id, s); }
  }
  if (!full) for (const i of prev.items) {
    if (shows.has(i.id)) continue;
    const s = await tvm(`/shows/${i.id}`);
    if (want(s)) shows.set(s.id, s);
  }
  const eps = new Set();
  for (let d = T - EP_WINDOW; d <= T; d++) {
    for (const e of (await tvm(`/schedule/web?date=${iso(d)}`)) || []) {
      const s = e._embedded?.show;
      if (want(s)) { eps.add('v' + s.id); if (!shows.has(s.id)) shows.set(s.id, s); }
    }
  }
  console.log(`${svc.name}: TVmaze web channel, ${shows.size} shows${full ? ' (full index scan)' : ''}`);
  return { current: [...shows.values()].map(tvmSlim), epKeys: [...eps], tvmaze: { scanned: full ? TODAY : meta.scanned, maxId } };
}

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
const keysBySvc = {}; // for counting titles found on only one of your services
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
  // very large services (Tubi, Pluto TV): the page gets only the most popular titles,
  // while a separate state file remembers every title so "added" and "left" stay accurate
  const cap = svc.cap || 0, stateFile = path.join(OUT, 'svc', `${svc.slug}.state.json`);
  const prevAll = cap ? ((await readJSON(stateFile))?.items || prev?.items || []) : (prev?.items || []);
  const fromTvm = svc.source === 'tvmaze';
  // use listed ids that TMDB still has, plus any provider whose name matches (skipping add-on versions sold through Amazon, Apple TV or Roku)
  const res = (svc.match || []).map(m => new RegExp(m, 'i'));
  const named = [...provList].filter(([, name]) => !/(amazon|apple tv|roku premium) channel/i.test(name) && res.some(re => re.test(name))).map(([id]) => id);
  const ids = fromTvm ? [] : [...new Set([...(svc.ids || []).filter(id => provList.has(id)), ...named])];
  const label = ids.map(id => `${id} "${provList.get(id)}"`).join(', ');
  let data = prev, stale = false, note = '';
  try {
    let current, epKeys, extra = {};
    if (fromTvm) {
      ({ current, epKeys, tvmaze: extra.tvmaze } = await tvmazeCatalog(svc, prev));
    } else {
      if (!ids.length) throw new Error('no matching TMDB provider found');
      console.log(`${svc.name}: provider ${label}`);
      const [movies, tv, eps] = await Promise.all([
        crawl('movie', ids), crawl('tv', ids),
        crawl('tv', ids, { 'air_date.gte': iso(T - EP_WINDOW), 'air_date.lte': TODAY })
      ]);
      current = [...[...movies.values()].map(r => slim('movie', r)), ...[...tv.values()].map(r => slim('tv', r))];
      epKeys = [...eps.keys()].map(id => 't' + id);
    }
    if (prev && current.length < prevAll.length * DROP_GUARD) throw new Error(`only ${current.length} titles vs ${prevAll.length} last run, keeping old data`);

    const baseline = !prev;
    const prevMap = new Map(prevAll.map(i => [key(i), i]));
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
      ...prevAll.filter(i => !curKeys.has(key(i))).map(i => ({ ...i, left: TODAY })),
      ...(prev?.gone || []).filter(i => !curKeys.has(key(i)) && ago(i.left) <= LEFT_WINDOW)
    ];
    data = {
      slug: svc.slug, updated: TODAY, region: REGION, tracking_since: prev?.tracking_since || TODAY,
      source: fromTvm ? 'tvmaze' : 'tmdb', providers: ids, ...extra, total: items.length, ...(cap ? { cap } : {}), epKeys, items, gone
    };
    await writeJSON(file, cap ? { ...data, items: items.slice(0, cap) } : data, ['items', 'gone']);
    if (cap) await writeJSON(stateFile, { slug: svc.slug, updated: TODAY, items: items.map(({ id, t, n, d, p, pop, f }) => ({ id, t, n, d, p, pop, f })) }, ['items']);
  } catch (e) {
    stale = true; note = e.message;
    console.warn(`${svc.name}: ${e.message}`);
  }
  if (!data) { summary.push({ slug: svc.slug, name: svc.name, color: svc.color, missing: true, note }); continue; }

  keysBySvc[svc.slug] = new Set(data.items.map(key));
  const epSet = new Set(data.epKeys || []);
  const newest = (a, b, f) => ((b[f] || '') > (a[f] || '')) - ((b[f] || '') < (a[f] || '')) || b.pop - a.pop;
  const pick = (list, f, n) => (f ? list.sort((a, b) => newest(a, b, f)) : list.sort((a, b) => b.pop - a.pop)).slice(0, n);
  for (const i of pick(data.items.filter(i => i.f && ago(i.f) <= ADDED_WINDOW), 'f', PER_SVC.added)) merge(combined.added, i, svc.slug, { f: i.f });
  for (const i of pick(data.items.filter(i => epSet.has(key(i))), '', PER_SVC.episodes)) merge(combined.episodes, i, svc.slug);
  for (const i of pick(data.items.filter(i => i.d && ago(i.d) >= 0 && ago(i.d) <= FRESH_WINDOW), 'd', PER_SVC.fresh)) merge(combined.fresh, i, svc.slug);
  for (const i of pick([...data.gone], 'left', PER_SVC.left)) merge(combined.left, i, svc.slug, { left: i.left });
  summary.push({
    slug: svc.slug, name: svc.name, color: svc.color, updated: data.updated, tracking_since: data.tracking_since,
    stale, note, total: data.total || data.items.length, ...(cap ? { cap } : {}),
    movies: data.items.filter(i => i.t === 'm').length, tv: data.items.filter(i => i.t !== 'm').length,
    added7: data.items.filter(i => i.f && ago(i.f) <= 7).length,
    added30: data.items.filter(i => i.f && ago(i.f) <= 30).length
  });
}

// how much of each service's catalog is on none of the other services you track
const seenOn = new Map();
for (const set of Object.values(keysBySvc)) for (const k of set) seenOn.set(k, (seenOn.get(k) || 0) + 1);
for (const s of summary) {
  const set = keysBySvc[s.slug];
  if (!set || !set.size) continue;
  s.unique = [...set].filter(k => seenOn.get(k) === 1).length;
  s.uniquePct = Math.round(s.unique / set.size * 100);
}
const byPop = (a, b) => b.pop - a.pop;
await writeJSON(path.join(OUT, 'new.json'), {
  updated: TODAY, region: REGION,
  // OMDb key for IMDb and Rotten Tomatoes ratings, from the OMDB_API_KEY secret. The page uses it in the browser, so it is readable on the public site.
  ...(process.env.OMDB_API_KEY ? { omdbKey: process.env.OMDB_API_KEY.trim() } : {}),
  windows: { added: ADDED_WINDOW, fresh: FRESH_WINDOW, episodes: EP_WINDOW, left: LEFT_WINDOW },
  services: summary, genres,
  added: [...combined.added.values()].sort((a, b) => (b.f > a.f) - (b.f < a.f) || byPop(a, b)),
  episodes: [...combined.episodes.values()].sort(byPop),
  fresh: [...combined.fresh.values()].sort((a, b) => (b.d > a.d) - (b.d < a.d) || byPop(a, b)),
  left: [...combined.left.values()].sort((a, b) => (b.left > a.left) - (b.left < a.left) || byPop(a, b))
}, ['services', 'added', 'episodes', 'fresh', 'left']);

console.log(`Done ${TODAY}: ${calls} API calls. ` + summary.map(s => `${s.name} ${s.total ?? 0}${s.stale ? ' (stale)' : ''}`).join(', '));
if (summary.every(s => s.stale || s.missing)) process.exit(1);
