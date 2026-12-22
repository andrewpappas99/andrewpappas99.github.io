// Service worker for the film database only.
//
// film-db-core.js (~3 MB over the wire) and film-db-tail.js (~5 MB) are the
// database. GitHub Pages caches them for ten minutes, so most visits revalidate
// the core before the page can start. This serves the copies already on the
// device at once and checks for a newer build in the background: a rebuilt
// database is downloaded then, and the page takes it up. Everything else is left
// to the browser, so the page itself is never stale.
const CACHE = 'cmr-db-v2';   // v2: the split database; activate drops v1's film-db.js
const DB_PATH = /\/film-db(-core|-tail)?\.js$/;
const HEAD_BYTES = 600;      // build-db.js writes the build date and film counts here

self.addEventListener('install', e => { self.skipWaiting(); });
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys().then(keys => Promise.all(keys.filter(k => k !== CACHE).map(k => caches.delete(k)))).then(() => self.clients.claim()));
});

// W/ only says the copy came compressed
const etag = res => (res.headers.get('etag') || res.headers.get('last-modified') || '').replace(/^W\//, '');

// GitHub Pages stamps every file with the time of the last deploy, so publishing
// anything at all makes an unchanged database look new, and each visitor used to
// download all of it again. Asking for the first few hundred bytes settles it:
// the same opening lines (build date, film counts) and the same length are the
// same build. Anything it can't settle is downloaded, and the page compares the
// films before saying so. Returns the response to store, or null for nothing new.
async function newer(url, was, stored) {
  const probe = await fetch(url, { headers: { Range: `bytes=0-${HEAD_BYTES - 1}` }, cache: 'no-store' });
  if (!probe.ok) return null;
  const same = etag(probe) !== '' && etag(probe) === was;
  if (probe.status !== 206) {   // a server without partial downloads has sent the whole file
    if (!same) return probe;
    if (probe.body) probe.body.cancel().catch(() => {});
    return null;
  }
  if (same) return null;
  const total = Number((probe.headers.get('content-range') || '').split('/')[1]);
  const head = await probe.text().catch(() => null), mine = await stored();
  if (mine && mine.size === total && await mine.slice(0, HEAD_BYTES).text() === head) return null;
  const full = await fetch(url, { cache: 'no-cache' });   // not a copy the browser held on to
  return full.ok ? full : null;
}

self.addEventListener('fetch', e => {
  const url = new URL(e.request.url);
  if (e.request.method !== 'GET' || url.origin !== self.location.origin || !DB_PATH.test(url.pathname)) return;
  e.respondWith((async () => {
    // No cache (storage off or full) still leaves the network
    let cache = null, cached;
    try { cache = await caches.open(CACHE); cached = await cache.match(e.request); } catch (err) { /* network only */ }
    if (cached) {
      const was = etag(cached), stored = async () => { const r = await cache.match(e.request); return r ? r.blob() : null; };
      e.waitUntil((async () => {
        const res = await newer(e.request.url, was, stored);
        if (!res) return;
        await cache.put(e.request, res);   // a full disk throws, and then there is nothing to announce
        const clients = await self.clients.matchAll({ type: 'window' });
        clients.forEach(c => c.postMessage({ type: 'db-updated' }));
      })().catch(() => {}));   // offline, or it couldn't be stored: the old copy still works
      return cached;
    }
    try {
      const res = await fetch(e.request);
      // A full disk must not cost the page a download that worked
      if (res.ok && cache) e.waitUntil(cache.put(e.request, res.clone()).catch(() => {}));
      return res;
    } catch (err) { return new Response('', { status: 503 }); }
  })());
});
