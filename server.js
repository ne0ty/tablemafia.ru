// Мини-сервер для онлайн-игры с разных устройств.
// Запуск:  npm i ws  &&  node server.js   (порт задаётся переменной PORT, по умолчанию 3000)
// Отдаёт index.html и хранит данные игры (в data.json рядом с файлом).
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const FILE = path.join(__dirname, 'data.json');
let data = {};
try { data = JSON.parse(fs.readFileSync(FILE, 'utf8')); } catch (e) {}
let timer;
const save = () => { clearTimeout(timer); timer = setTimeout(() => fs.writeFile(FILE, JSON.stringify(data), () => {}), 500); };
const par = p => p.split('/').slice(0, -1).join('/');
const srv = http.createServer((req, res) => {
  fs.readFile(path.join(__dirname, 'index.html'), (e, b) => {
    if (e) { res.writeHead(404); return res.end('index.html not found'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(b);
  });
});
const wss = new WebSocketServer({ server: srv, path: '/ws' });
wss.on('connection', ws => {
  ws.subs = [];
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (typeof m.p === 'string' && m.p.length > 300) return;
    const send = o => ws.readyState === 1 && ws.send(JSON.stringify({ id: m.id, ...o }));
    if (m.op === 'sub') { ws.subs.push({ t: m.t, p: m.p }); return; }
    if (m.op === 'get') return send({ data: data[m.p] ?? null });
    if (m.op === 'list') return send({ docs: Object.keys(data).filter(k => par(k) === m.p).map(k => ({ id: k.split('/').pop(), data: data[k] })) });
    if (m.op === 'set') data[m.p] = m.data;
    else if (m.op === 'update') { if (!data[m.p]) return send({ err: 'no doc' }); data[m.p] = { ...data[m.p], ...m.data }; }
    else if (m.op === 'delete') delete data[m.p];
    else return;
    save(); send({ ok: 1 });
    wss.clients.forEach(c => c.readyState === 1 && c.subs.forEach(s => {
      if (s.t === 'd' ? s.p === m.p : s.p === par(m.p)) c.send(JSON.stringify({ ev: 1, p: m.p }));
    }));
  });
});
srv.listen(PORT, () => console.log('TABLEMAFIA: http://localhost:' + PORT));
