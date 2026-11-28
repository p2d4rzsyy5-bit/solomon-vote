// 솔로몬의 지끈지끈 판결쇼 — 로그인 없는 실시간 투표 서버
// 외부 패키지 없이 Node.js 기본 모듈만 사용합니다.
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const PORT = Number(process.env.PORT) || 3000;
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const JUDGE_KEY = process.env.JUDGE_KEY || '';
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const STATE_FILE = path.join(DATA_DIR, 'state.json');
const PUBLIC_DIR = path.join(__dirname, 'public');

if (!ADMIN_KEY) {
  console.warn('[경고] ADMIN_KEY 환경 변수가 없습니다. 관리자 기능(공개/마감/초기화)을 쓸 수 없습니다.');
}

// ---------- 상태 ----------
const seed = JSON.parse(fs.readFileSync(path.join(__dirname, 'polls.json'), 'utf8'));
const SHOWS = seed.shows;
if (!JUDGE_KEY) console.warn('[경고] JUDGE_KEY 환경 변수가 없습니다. 심사위원 전용 페이지는 관리자만 볼 수 있습니다.');

function loadState() {
  let saved = null;
  try { saved = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')); } catch {}
  const polls = seed.polls.map((p) => {
    const s = saved && saved.polls && saved.polls[p.id];
    return {
      id: p.id,
      show: p.show || 'solomon',
      question: p.question,
      options: p.options,
      hidden: s ? !!s.hidden : !!p.hidden,
      closed: s ? !!s.closed : !!p.closed,
      revealed: s ? !!s.revealed : false,
    };
  });
  const votes = {};
  for (const p of polls) {
    const v = (saved && saved.votes && saved.votes[p.id]) || {};
    const valid = new Set(p.options.map((o) => o.id));
    votes[p.id] = {};
    for (const [voter, opt] of Object.entries(v)) if (valid.has(opt)) votes[p.id][voter] = opt;
  }
  return { polls, votes };
}

const state = loadState();

let saveTimer = null;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    const out = { polls: {}, votes: state.votes };
    for (const p of state.polls) out.polls[p.id] = { hidden: p.hidden, closed: p.closed, revealed: p.revealed };
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      fs.writeFileSync(STATE_FILE + '.tmp', JSON.stringify(out));
      fs.renameSync(STATE_FILE + '.tmp', STATE_FILE);
    } catch (e) { console.error('저장 실패:', e.message); }
  }, 300);
}

function counts(pollId) {
  const c = {};
  for (const opt of Object.values(state.votes[pollId] || {})) c[opt] = (c[opt] || 0) + 1;
  return c;
}

function showOf(name) { return SHOWS[name] ? name : 'solomon'; }
function viewerCount(show) { let n = 0; for (const c of clients) if (c.show === show) n++; return n; }
function publicView(show, isAdmin, canView) {
  const meta = SHOWS[show];
  if (!canView) return { show: meta, locked: true, polls: [], viewers: viewerCount(show) };
  return {
    show: meta,
    locked: false,
    polls: state.polls
      .filter((p) => p.show === show && (isAdmin || !p.hidden))
      .map((p) => {
        // 결과 비공개 투표: 관리자가 "결과 공개하기"를 누르기 전까지 참여자에게 득표 수를 보내지 않음
        const hide = !!meta.hideResults && !isAdmin && !p.revealed;
        return { ...p, counts: hide ? {} : counts(p.id), resultsHidden: hide, hideResults: !!meta.hideResults };
      }),
    viewers: viewerCount(show),
  };
}

// ---------- 실시간 (Server-Sent Events) ----------
const clients = new Set(); // { res, show, isAdmin, canView }

function broadcast() {
  const cache = new Map();
  for (const c of clients) {
    const k = c.show + '|' + c.isAdmin + '|' + c.canView;
    if (!cache.has(k)) cache.set(k, 'data: ' + JSON.stringify(publicView(c.show, c.isAdmin, c.canView)) + '\n\n');
    c.res.write(cache.get(k));
  }
}
let bTimer = null;
function scheduleBroadcast() {
  if (bTimer) return;
  bTimer = setTimeout(() => { bTimer = null; broadcast(); }, 120);
}
setInterval(() => { for (const c of clients) c.res.write(': ping\n\n'); }, 25000);

// ---------- 유틸 ----------
function keyMatches(given, secret) {
  if (!secret || typeof given !== 'string') return false;
  const a = Buffer.from(given), b = Buffer.from(secret);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
function isAdminReq(req) {
  const k = req.headers['x-admin-key'] || new URL(req.url, 'http://x').searchParams.get('key') || '';
  return keyMatches(k, ADMIN_KEY);
}
function isJudgeReq(req) {
  const k = req.headers['x-judge-key'] || new URL(req.url, 'http://x').searchParams.get('jkey') || '';
  return keyMatches(k, JUDGE_KEY);
}
function canViewShow(show, req, admin) {
  return !SHOWS[show].judgeOnly || admin || isJudgeReq(req);
}
function json(res, code, body) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(body));
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    req.on('data', (ch) => { data += ch; if (data.length > 10_000) { reject(new Error('too large')); req.destroy(); } });
    req.on('end', () => { try { resolve(data ? JSON.parse(data) : {}); } catch { reject(new Error('bad json')); } });
    req.on('error', reject);
  });
}
const VOTER_RE = /^[A-Za-z0-9_-]{16,64}$/;

// 같은 IP에서 너무 잦은 요청 막기 (1분에 120회)
const hits = new Map();
function limited(req) {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  const now = Date.now();
  const h = hits.get(ip) || { n: 0, t: now };
  if (now - h.t > 60_000) { h.n = 0; h.t = now; }
  h.n++; hits.set(ip, h);
  return h.n > 120;
}
setInterval(() => { const now = Date.now(); for (const [k, v] of hits) if (now - v.t > 120_000) hits.delete(k); }, 60_000);

const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml', '.png': 'image/png', '.ico': 'image/x-icon' };

// ---------- 라우팅 ----------
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  const p = url.pathname;

  try {
    if (p === '/api/events' && req.method === 'GET') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
      const show = showOf(url.searchParams.get('show'));
      const admin = isAdminReq(req);
      const c = { res, show, isAdmin: admin, canView: canViewShow(show, req, admin) };
      clients.add(c);
      res.write('retry: 3000\n\n');
      res.write('data: ' + JSON.stringify(publicView(show, c.isAdmin, c.canView)) + '\n\n');
      scheduleBroadcast(); // 접속자 수 갱신
      req.on('close', () => { clients.delete(c); scheduleBroadcast(); });
      return;
    }

    if (p === '/api/state' && req.method === 'GET') {
      const admin = isAdminReq(req);
      const show = showOf(url.searchParams.get('show'));
      const canView = canViewShow(show, req, admin);
      const voter = url.searchParams.get('voter') || '';
      const mine = {};
      if (canView && VOTER_RE.test(voter)) for (const pl of state.polls) if (pl.show === show && state.votes[pl.id][voter]) mine[pl.id] = state.votes[pl.id][voter];
      return json(res, 200, { ...publicView(show, admin, canView), mine, admin, judge: isJudgeReq(req) });
    }

    if (p === '/api/vote' && req.method === 'POST') {
      if (limited(req)) return json(res, 429, { error: '요청이 너무 많습니다. 잠시 후 다시 시도하세요.' });
      const { pollId, voterId, optionId } = await readBody(req);
      const poll = state.polls.find((x) => x.id === pollId);
      if (!poll || poll.hidden) return json(res, 404, { error: '없는 투표입니다.' });
      if (!canViewShow(poll.show, req, isAdminReq(req))) return json(res, 403, { error: '심사위원 코드가 필요합니다.' });
      if (poll.closed) return json(res, 409, { error: '마감된 투표입니다.' });
      if (typeof voterId !== 'string' || !VOTER_RE.test(voterId)) return json(res, 400, { error: '잘못된 요청입니다.' });
      if (optionId === null) delete state.votes[poll.id][voterId];
      else if (poll.options.some((o) => o.id === optionId)) state.votes[poll.id][voterId] = optionId;
      else return json(res, 400, { error: '없는 선택지입니다.' });
      save(); scheduleBroadcast();
      return json(res, 200, { ok: true });
    }

    if (p === '/api/admin/poll' && req.method === 'POST') {
      if (!isAdminReq(req)) return json(res, 403, { error: '관리자 키가 맞지 않습니다.' });
      const { pollId, hidden, closed, reset, revealed } = await readBody(req);
      const poll = state.polls.find((x) => x.id === pollId);
      if (!poll) return json(res, 404, { error: '없는 투표입니다.' });
      if (typeof hidden === 'boolean') poll.hidden = hidden;
      if (typeof closed === 'boolean') poll.closed = closed;
      if (typeof revealed === 'boolean') poll.revealed = revealed;
      if (reset === true) state.votes[poll.id] = {};
      save(); scheduleBroadcast();
      return json(res, 200, { ok: true });
    }

    if (p === '/api/judge/check' && req.method === 'GET') {
      return json(res, isJudgeReq(req) ? 200 : 403, { judge: isJudgeReq(req) });
    }

    if (p === '/api/admin/check' && req.method === 'GET') {
      return json(res, isAdminReq(req) ? 200 : 403, { admin: isAdminReq(req) });
    }

    if (p === '/healthz') return json(res, 200, { ok: true });

    // 정적 파일
    if (req.method !== 'GET' && req.method !== 'HEAD') return json(res, 405, { error: 'method not allowed' });
    const pageRoutes = ['/', '/admin', '/party', '/party/', '/party/admin', '/admin/'];
    let file = pageRoutes.includes(p) ? '/index.html' : p;
    const full = path.normalize(path.join(PUBLIC_DIR, file));
    if (!full.startsWith(PUBLIC_DIR)) return json(res, 403, { error: 'forbidden' });
    fs.readFile(full, (err, buf) => {
      if (err) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('페이지를 찾을 수 없습니다.'); }
      res.writeHead(200, { 'Content-Type': MIME[path.extname(full)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
      res.end(buf);
    });
  } catch (e) {
    json(res, 400, { error: '잘못된 요청입니다.' });
  }
});

server.listen(PORT, () => console.log(`판결쇼 서버 실행 중: http://localhost:${PORT}`));
