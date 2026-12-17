/* Service Monitor — PWA offline-shell (консервативная стратегия).
   /static/*: network-first + fallback в кэш (статика меняется на деплое —
   кэш только для офлайна, не для скорости). Навигации: network-first,
   офлайн -> /static/offline.html. /api/* и SSE НЕ перехватываются и не
   кэшируются (живые данные). Имя кэша версионируется: старое удаляется. */
var CACHE = 'sm-offline-v1';
var OFFLINE_URL = '/static/offline.html';

self.addEventListener('install', function(e){
  e.waitUntil(
    caches.open(CACHE)
      .then(function(c){ return c.add(OFFLINE_URL); })
      .then(function(){ return self.skipWaiting(); })
  );
});

self.addEventListener('activate', function(e){
  e.waitUntil(
    caches.keys().then(function(keys){
      return Promise.all(keys.map(function(k){
        if (k !== CACHE) return caches.delete(k);
      }));
    }).then(function(){ return self.clients.claim(); })
  );
});

self.addEventListener('fetch', function(e){
  var req = e.request;
  if (req.method !== 'GET') return;
  var url;
  try { url = new URL(req.url); } catch(_) { return; }
  if (url.origin !== self.location.origin) return;
  if (url.pathname.indexOf('/api/') === 0) return;   // live-данные и SSE — мимо SW
  if (req.mode === 'navigate') {
    e.respondWith(fetch(req).catch(function(){
      return caches.match(OFFLINE_URL).then(function(r){ return r || Response.error(); });
    }));
    return;
  }
  if (url.pathname.indexOf('/static/') === 0) {
    e.respondWith(fetch(req).then(function(res){
      var copy = res.clone();
      caches.open(CACHE).then(function(c){ c.put(req, copy); }).catch(function(){});
      return res;
    }).catch(function(){
      return caches.match(req).then(function(r){ return r || Response.error(); });
    }));
  }
});
