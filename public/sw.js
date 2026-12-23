const CACHE_NAME = 'syncroom-v1';

self.addEventListener('install', (event) => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(self.clients.claim());
});

self.addEventListener('fetch', (event) => {
  const url = event.request.url;

  // Never cache Socket.io or external YouTube requests
  if (url.includes('/socket.io/') || url.includes('youtube.com') || url.includes('ytimg.com')) {
    return;
  }

  // Network-first fallback so the app stays up to date and passes PWABuilder checks
  event.respondWith(
    fetch(event.request).catch(() => caches.match(event.request))
  );
});
