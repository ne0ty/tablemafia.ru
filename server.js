// Сервер для онлайн-игры TABLEMAFIA: общая база (WebSocket) + отдача index.html.
// Запуск:  npm i  &&  node server.js
// Переменные окружения:
//   PORT             порт (по умолчанию 3000; хостинги задают сами)
//   DATA_DIR         папка для data.json (по умолчанию рядом с server.js). На хостинге укажите путь на ПОСТОЯННОМ диске, иначе данные пропадут при перезапуске
//   ALLOWED_ORIGINS  необязательно: список адресов сайта через запятую, которым можно подключаться (например https://tablemafia.ru,https://user.github.io). Пусто = любые
//   SERVE_INDEX      '0' = не отдавать index.html (если фронтенд лежит на другом хостинге)
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || __dirname;
const FILE = path.join(DATA_DIR, 'data.json');
const ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim().replace(/\/+$/, '')).filter(Boolean);
const SERVE_INDEX = process.env.SERVE_INDEX !== '0';

// --- хранилище (без прототипа, чтобы ключи вроде "__proto__" не ломали объект) ---
const data = Object.create(null);
try { fs.mkdirSync(DATA_DIR, { recursive: true }); } catch (e) {}
try { Object.assign(data, JSON.parse(fs.readFileSync(FILE, 'utf8'))); console.log('Загружено документов:', Object.keys(data).length); }
catch (e) { if (e.code !== 'ENOENT') console.error('Не удалось прочитать', FILE, e.message); }

let timer, saving = false, dirty = false;
const flush = () => {
  if (saving) { dirty = true; return; }
  saving = true; dirty = false;
  const tmp = FILE + '.tmp';
  fs.writeFile(tmp, JSON.stringify(data), err => {
    if (err) { saving = false; console.error('Ошибка записи данных:', err.message); return; }
    fs.rename(tmp, FILE, err2 => { saving = false; if (err2) console.error('Ошибка записи данных:', err2.message); if (dirty) flush(); });
  });
};
const save = () => { clearTimeout(timer); timer = setTimeout(flush, 500); };
const flushSync = () => { try { fs.writeFileSync(FILE, JSON.stringify(data)); } catch (e) { console.error('Ошибка записи данных:', e.message); } };
let closing = false;
const shutdown = () => { if (closing) return; closing = true; clearTimeout(timer); flushSync(); process.exit(0); };
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);
process.on('uncaughtException', e => console.error('uncaughtException:', e));

const par = p => p.split('/').slice(0, -1).join('/');
const okPath = p => typeof p === 'string' && p.length > 0 && p.length <= 300;

// --- HTTP ---
const srv = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end('{"ok":true}'); }
  if (!SERVE_INDEX) { res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('TABLEMAFIA backend. WebSocket: /ws'); }
  fs.readFile(path.join(__dirname, 'index.html'), (e, b) => {
    if (e) { res.writeHead(404); return res.end('index.html not found'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(b);
  });
});

// --- WebSocket ---
const wss = new WebSocketServer({
  server: srv, path: '/ws', maxPayload: 1 << 20,
  verifyClient: info => !ORIGINS.length || !info.origin || ORIGINS.includes(info.origin.replace(/\/+$/, ''))
});
wss.on('error', e => console.error('wss error:', e.message));
wss.on('connection', ws => {
  ws.subs = new Set(); ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    const send = o => ws.readyState === 1 && ws.send(JSON.stringify({ id: m.id, ...o }));
    if (m.op === 'ping') return send({ ok: 1 });
    if (m.op === 'sub' || m.op === 'unsub') {
      if (!okPath(m.p) || (m.t !== 'd' && m.t !== 'c')) return;
      const k = m.t + '|' + m.p;
      if (m.op === 'sub') ws.subs.add(k); else ws.subs.delete(k);
      return;
    }
    if (!okPath(m.p)) return send({ err: 'bad path' });
    if (m.op === 'get') return send({ data: data[m.p] ?? null });
    if (m.op === 'list') return send({ docs: Object.keys(data).filter(k => par(k) === m.p).map(k => ({ id: k.split('/').pop(), data: data[k] })) });
    if (m.op === 'set' || m.op === 'update') {
      if (!m.data || typeof m.data !== 'object') return send({ err: 'bad data' });
      if (m.op === 'set') data[m.p] = m.data;
      else { if (!data[m.p]) return send({ err: 'no doc' }); data[m.p] = { ...data[m.p], ...m.data }; }
    } else if (m.op === 'delete') delete data[m.p];
    else return send({ err: 'bad op' });
    save(); send({ ok: 1 });
    const dk = 'd|' + m.p, ck = 'c|' + par(m.p);
    wss.clients.forEach(c => { if (c.readyState === 1 && (c.subs.has(dk) || c.subs.has(ck))) c.send(JSON.stringify({ ev: 1, p: m.p })); });
  });
});
// проверка живых соединений: прокси не рвёт канал, «мёртвые» клиенты отключаются
setInterval(() => wss.clients.forEach(c => { if (!c.alive) return c.terminate(); c.alive = false; try { c.ping(); } catch (e) {} }), 30000);

srv.listen(PORT, () => console.log('TABLEMAFIA: http://localhost:' + PORT + '  (WebSocket /ws, данные: ' + FILE + ')'));
