// offline play: newest copy when the net is there, saved copy when it isn't
const CACHE='rubaiya-v2';
const FONTS='https://fonts.googleapis.com/css2?family=Cairo:wght@500;700;900&family=Lalezar&display=swap';
const FILES=['./','index.html','meanings.js?v=1','versus.js?v=6','words-ar.txt','words-en.txt','manifest.webmanifest','icon-192.png','icon-512.png','apple-touch-icon.png'];
self.addEventListener('install',e=>e.waitUntil((async()=>{
  const c=await caches.open(CACHE);
  await c.addAll(FILES.map(f=>new Request(f,{cache:'reload'})));
  try{const r=await fetch(FONTS),css=await r.clone().text();await c.put(FONTS,r);
    await Promise.all((css.match(/https:\/\/fonts\.gstatic\.com[^)]+/g)||[]).map(u=>c.add(u).catch(()=>{})))}catch(err){}
  await self.skipWaiting()})()));
self.addEventListener('activate',e=>e.waitUntil(caches.keys().then(k=>Promise.all(k.filter(n=>n!==CACHE).map(n=>caches.delete(n)))).then(()=>self.clients.claim())));
self.addEventListener('fetch',e=>{
  const req=e.request,url=new URL(req.url),font=/^fonts\.(googleapis|gstatic)\.com$/.test(url.hostname);
  if(req.method!=='GET'||!(font||url.origin===location.origin))return;
  e.respondWith((async()=>{
    const c=await caches.open(CACHE),saved=await c.match(req,{ignoreVary:true})||(req.mode==='navigate'?await c.match('./'):undefined);
    if(font&&saved)return saved;
    const net=fetch(req).then(r=>{if(r.ok||r.type==='opaque')c.put(req,r.clone());return r});
    if(!saved)return net;
    // a weak signal shouldn't leave the game hanging
    return Promise.race([net.then(r=>r.ok?r:saved),new Promise(res=>setTimeout(res,3000,saved))]).catch(()=>saved)})())});
