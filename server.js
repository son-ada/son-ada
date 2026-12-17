// Son Ada sunucusu: oyun dosyalarını yayınlar ve aynı odadaki oyuncuların mesajlarını iletir.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, MAX = 16;
const FILES = { 'index.html': 'text/html; charset=utf-8', 'p0.glb': 'model/gltf-binary', 'p1.glb': 'model/gltf-binary', 'p2.glb': 'model/gltf-binary', 'p3.glb': 'model/gltf-binary', 'p4.glb': 'model/gltf-binary', 'p5.glb': 'model/gltf-binary', 'p6.glb': 'model/gltf-binary', 'grass.jpg': 'image/jpeg', 'grassn.jpg': 'image/jpeg', 'brick.jpg': 'image/jpeg', 'wood.jpg': 'image/jpeg', 'water.jpg': 'image/jpeg', 'light.hdr': 'application/octet-stream', 'car.glb': 'model/gltf-binary', 'awm.glb': 'model/gltf-binary', 'helmet.glb': 'model/gltf-binary', 'sandbagA.glb': 'model/gltf-binary', 'sandbagB.glb': 'model/gltf-binary', 'fire.glb': 'model/gltf-binary', 'school.glb': 'model/gltf-binary', 'panelA.glb': 'model/gltf-binary', 'panelB.glb': 'model/gltf-binary', 'guns.glb': 'model/gltf-binary', 'gm6.glb': 'model/gltf-binary', 'plane.glb': 'model/gltf-binary', 'woodhouse.glb': 'model/gltf-binary', 'train.glb': 'model/gltf-binary', 'fir.glb': 'model/gltf-binary', 'plants.glb': 'model/gltf-binary', 'car_2cv.glb': 'model/gltf-binary', 'car_doutrive.glb': 'model/gltf-binary', 'car_olds.glb': 'model/gltf-binary', 'car_aston.glb': 'model/gltf-binary', 'car_corvette.glb': 'model/gltf-binary', 'car_lancia.glb': 'model/gltf-binary', 'car_truck.glb': 'model/gltf-binary', 'sheep.glb': 'model/gltf-binary', 'wildwest.glb': 'model/gltf-binary', 'slum.glb': 'model/gltf-binary', 'outpost.glb': 'model/gltf-binary', 'statue.glb': 'model/gltf-binary', 'car_sport.glb': 'model/gltf-binary' };

const server = http.createServer((req, res) => {
  const name = req.url.split('?')[0].slice(1) || 'index.html';
  if (name === 'health') return res.end('sonada');
  if (!Object.prototype.hasOwnProperty.call(FILES, name)) { res.writeHead(404); return res.end(); }
  res.writeHead(200, { 'Content-Type': FILES[name], 'Cache-Control': name === 'index.html' ? 'no-cache' : 'max-age=86400' });
  fs.createReadStream(path.join(__dirname, name)).pipe(res);
});

const rooms = new Map();
let nextId = 1;
const list = r => [...r.clients.values()].map(c => ({ id: c.id, name: c.name, skin: c.skin }));
const send = (ws, m) => { if (ws.readyState === 1 && ws.bufferedAmount < 1e6) ws.send(JSON.stringify(m)); };
const all = (r, m, except) => r.clients.forEach(c => { if (c !== except) send(c.ws, m); });

new WebSocketServer({ server, maxPayload: 16 * 1024, perMessageDeflate: { threshold: 512 } }).on('connection', ws => {
  let room = null, me = null;
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'join') {
      if (room) return;
      const code = String(m.room || 'ADA').slice(0, 8);
      let r = rooms.get(code);
      if (!r) { if (rooms.size >= 50) return send(ws, { t: 'error', text: 'Sunucu dolu.' }); r = { clients: new Map(), host: 0, started: false }; rooms.set(code, r); }
      if (r.clients.size >= MAX) return send(ws, { t: 'error', text: 'Oda dolu.' });
      me = { ws, id: nextId++, name: String(m.name || 'Oyuncu').slice(0, 14), skin: Math.abs(m.skin | 0) % 12 };
      room = { r, code };
      r.clients.set(me.id, me);
      if (!r.host) r.host = me.id;
      send(ws, { t: 'joined', id: me.id, host: r.host, players: list(r) });
      return all(r, { t: 'players', players: list(r) }, me);
    }
    if (!room) return;
    const { r } = room;
    if (m.t === 'start') {
      if (me.id !== r.host) return;
      return all(r, { t: 'start', team: !!m.team, seed: m.seed | 0, biome: ['orman', 'col', 'kar', 'sehir'].includes(m.biome) ? m.biome : 'orman', weather: (m.weather | 0) % 4, players: list(r) });
    }
    if (['joined', 'players', 'hostleft', 'error'].includes(m.t)) return;
    m.from = me.id;
    all(r, m, me);
  });
  ws.on('close', () => {
    if (!room) return;
    const { r, code } = room;
    r.clients.delete(me.id);
    if (me.id === r.host) { all(r, { t: 'hostleft' }); rooms.delete(code); return; }
    if (!r.clients.size) rooms.delete(code); else all(r, { t: 'players', players: list(r) });
  });
});

setInterval(() => rooms.forEach(r => r.clients.forEach(c => { if (!c.ws.alive) return c.ws.terminate(); c.ws.alive = false; c.ws.ping(); })), 30000);
server.listen(PORT, () => console.log('Son Ada sunucusu hazır: ' + PORT));
