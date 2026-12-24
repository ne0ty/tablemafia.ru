// Сервер для онлайн-игры TABLEMAFIA: общая база (WebSocket) + отдача index.html.
// Запуск:  npm i  &&  node server.js
// Переменные окружения:
//   PORT             порт (по умолчанию 3000; хостинги задают сами)
//   DATA_DIR         папка для data.json (по умолчанию рядом с server.js). На хостинге укажите путь на ПОСТОЯННОМ диске, иначе данные пропадут при перезапуске
//   ALLOWED_ORIGINS  необязательно: список адресов сайта через запятую, которым можно подключаться (например https://tablemafia.ru,https://user.github.io). Пусто = любые
//   SERVE_INDEX      '0' = не отдавать index.html (если фронтенд лежит на другом хостинге)
//   TURN_API_URL     адрес, по которому TURN-провайдер выдаёт список серверов (Metered: https://ИМЯ.metered.live/api/v1/turn/credentials?apiKey=КЛЮЧ). Нужен для видео между разными сетями
//   TURN_URLS / TURN_USERNAME / TURN_CREDENTIAL   вариант без API: адреса TURN через запятую (turn:host:3478,turns:host:443?transport=tcp), логин и пароль
//   UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN   бесплатная база Upstash: в ней хранятся аккаунты (accounts/ и nicks/), чтобы они не пропадали при перезапуске и обновлении сервера на Render
//   PRESENCE_GRACE_MS  сколько мс ждать переподключения игрока, прежде чем убрать его из лобби (по умолчанию 15000)
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || __dirname;
const FILE = path.join(DATA_DIR, 'data.json');
const ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim().replace(/\/+$/, '')).filter(Boolean);
const SERVE_INDEX = process.env.SERVE_INDEX !== '0';
const GRACE = +process.env.PRESENCE_GRACE_MS || 15000;
const UP_URL = process.env.UPSTASH_REDIS_REST_URL, UP_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN, UP_KEY = 'tablemafia:docs';
const KEEP = p => p.startsWith('accounts/') || p.startsWith('nicks/') || p.startsWith('pub/') || p.startsWith('inbox/');

// --- хранилище (без прототипа, чтобы ключи вроде "__proto__" не ломали объект) ---
const data = Object.create(null);
try { fs.mkdirSync(DATA_DIR, { recursive: true }); } catch (e) {}
try { Object.assign(data, JSON.parse(fs.readFileSync(FILE, 'utf8'))); console.log('Загружено документов:', Object.keys(data).length); }
catch (e) { if (e.code !== 'ENOENT') console.error('Не удалось прочитать', FILE, e.message); }

// --- постоянное хранение аккаунтов во внешней базе (Upstash Redis через REST) ---
const up = async cmd => {
  const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd), signal: AbortSignal.timeout(8000) });
  const j = await r.json(); if (j.error) throw new Error(j.error); return j.result;
};
async function loadRemote() {
  if (!UP_URL || !UP_TOKEN) { console.log('Внешняя база не настроена: аккаунты хранятся только в ' + FILE); return; }
  try {
    const flat = (await up(['HGETALL', UP_KEY])) || [], remote = new Set();
    for (let i = 0; i + 1 < flat.length; i += 2) { try { data[flat[i]] = JSON.parse(flat[i + 1]); remote.add(flat[i]); } catch (e) {} }
    const extra = Object.keys(data).filter(k => KEEP(k) && !remote.has(k)); // то, что есть только в локальном файле, переносим во внешнюю базу
    if (extra.length) { const args = ['HSET', UP_KEY]; extra.forEach(k => args.push(k, JSON.stringify(data[k]))); await up(args); }
    console.log('Внешняя база подключена. Аккаунтов и логинов загружено:', remote.size, ', перенесено:', extra.length);
  } catch (e) { console.error('Не удалось подключиться к внешней базе:', e.message); }
}
let upQ = Promise.resolve();
const keep = p => {
  if (!UP_URL || !UP_TOKEN || !KEEP(p)) return;
  // записи идут строго по очереди, и в базу уходит актуальная версия документа на момент отправки
  upQ = upQ.then(async () => {
    for (let t = 0; t < 3; t++) {
      try { await up(data[p] ? ['HSET', UP_KEY, p, JSON.stringify(data[p])] : ['HDEL', UP_KEY, p]); return; }
      catch (e) { console.error('Ошибка записи во внешнюю базу:', e.message); await new Promise(r => setTimeout(r, 2000)); }
    }
  });
};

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

// --- ICE (TURN) для видеосвязи: данные берутся из переменных окружения, в код сайта их вписывать не нужно ---
let iceCache = { t: 0, v: null };
async function getIce() {
  if (process.env.TURN_API_URL) {
    if (iceCache.v && Date.now() - iceCache.t < 30 * 60 * 1000) return iceCache.v;
    try {
      const r = await fetch(process.env.TURN_API_URL, { signal: AbortSignal.timeout(5000) });
      const j = await r.json();
      if (Array.isArray(j) && j.length) { iceCache = { t: Date.now(), v: j }; return j; }
      console.error('TURN_API_URL: неожиданный ответ');
    } catch (e) { console.error('TURN_API_URL ошибка:', e.message); }
    return iceCache.v || [];
  }
  if (process.env.TURN_URLS) return [{ urls: process.env.TURN_URLS.split(',').map(x => x.trim()).filter(Boolean), username: process.env.TURN_USERNAME || '', credential: process.env.TURN_CREDENTIAL || '' }];
  return [];
}

// --- HTTP ---
const srv = http.createServer((req, res) => {
  if (req.url.split('?')[0] === '/ice') {
    return getIce().then(v => { res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' }); res.end(JSON.stringify({ iceServers: v })); })
      .catch(() => { res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' }); res.end('{"iceServers":[]}'); });
  }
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
const notify = p => {
  const dk = 'd|' + p, ck = 'c|' + par(p);
  wss.clients.forEach(c => { if (c.readyState === 1 && (c.subs.has(dk) || c.subs.has(ck))) c.send(JSON.stringify({ ev: 1, p })); });
};
wss.on('connection', ws => {
  ws.subs = new Set(); ws.eph = new Set(); ws.alive = true;
  // «временные» документы (игрок в лобби) удаляются, если их владелец отключился и не вернулся за GRACE мс
  ws.on('close', () => ws.eph.forEach(p => setTimeout(() => {
    if ([...wss.clients].some(c => c !== ws && c.eph && c.eph.has(p))) return;
    if (data[p]) { delete data[p]; save(); notify(p); }
  }, GRACE)));
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    const send = o => ws.readyState === 1 && ws.send(JSON.stringify({ id: m.id, ...o }));
    if (m.op === 'ping') return send({ ok: 1 });
    // список всех аккаунтов и логинов никому не отдаём
    if ((m.op === 'list' || m.t === 'c') && /^(accounts|nicks)$/.test(m.p)) return send({ err: 'forbidden' });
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
      if (m.op === 'set') { data[m.p] = m.data; if (m.eph === 1) ws.eph.add(m.p); }
      else { if (!data[m.p]) return send({ err: 'no doc' }); data[m.p] = { ...data[m.p], ...m.data }; }
    } else if (m.op === 'delete') { delete data[m.p]; ws.eph.delete(m.p); }
    else return send({ err: 'bad op' });
    save(); keep(m.p); send({ ok: 1 });
    notify(m.p);
  });
});
// проверка живых соединений: прокси не рвёт канал, «мёртвые» клиенты отключаются
setInterval(() => wss.clients.forEach(c => { if (!c.alive) return c.terminate(); c.alive = false; try { c.ping(); } catch (e) {} }), 30000);

loadRemote().then(() => srv.listen(PORT, () => console.log('TABLEMAFIA: http://localhost:' + PORT + '  (WebSocket /ws, данные: ' + FILE + ')')));
