// Server Dusty Mile – bản 4. Chạy: npm install && npm start
const fs = require('fs'), crypto = require('crypto');
const http = require('http'), { WebSocketServer } = require('ws');
const web = http.createServer((q, r) => {
  if (q.url === '/health' || q.url === '/') {
    r.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    return r.end(JSON.stringify({ ok: true, service: 'SOASHH multiplayer', websocket: true }));
  }
  r.writeHead(404, { 'content-type': 'application/json; charset=utf-8' });
  r.end(JSON.stringify({ error: 'Not found' }));
});
const wss = new WebSocketServer({ server: web, maxPayload: 65536 });
let pid = 0;
const COLORS = ['#4f9bd9', '#e0554a', '#55b96a', '#e6b32e', '#a875d6', '#36c2bd', '#ef83b5', '#f08a3c'];
const teams = new Map(); // ID -> {id,name,max,started,members:[ws]}; người đầu tiên là Leader
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const err = (ws, text) => send(ws, { t: 'error', text });
let busy = 0, tick = Date.now(); // độ trễ xử lý của server (ms)
setInterval(() => { const n = Date.now(); busy = Math.max(n - tick - 500, busy * 0.8); tick = n; }, 500);
const clean = (s, n) => String(s || '').trim().slice(0, n);

const EMPTY_MS = +process.env.EMPTY_MS || 30000;
const { UPSTASH_REDIS_REST_URL: RURL, UPSTASH_REDIS_REST_TOKEN: RTOK, DATA_FILE = 'teams.json' } = process.env;
const hash = k => crypto.createHash('sha256').update(k).digest('hex'); // không lưu khóa gốc
let dirty = false;
const redis = async cmd => (await (await fetch(RURL, { method: 'POST', headers: { authorization: 'Bearer ' + RTOK }, body: JSON.stringify(cmd) })).json()).result;
const dump = () => JSON.stringify([...teams.values()].map(t => ({ id: t.id, name: t.name, max: t.max, started: t.started, lead: t.lead,
  roster: [...t.roster], drops: [...t.drops], dropId: t.dropId, save: t.save })));
async function flush() {
  if (!dirty) return; dirty = false;
  try { if (RURL) await redis(['SET', 'soashh', dump()]); else fs.writeFileSync(DATA_FILE, dump()); }
  catch (e) { dirty = true; console.error('Lưu thất bại:', e.message); }
}
async function load() {
  let raw; try { raw = RURL ? await redis(['GET', 'soashh']) : fs.readFileSync(DATA_FILE, 'utf8'); } catch (e) { return console.log('Chưa có dữ liệu cũ'); }
  for (const d of JSON.parse(raw || '[]')) { const t = { ...d, members: [], roster: new Map(d.roster), drops: new Map(d.drops), colors: new Map() }; teams.set(t.id, t); arm(t); }
}
function drop(t, text) { // xóa hẳn Team
  clearTimeout(t.kill); clearTimeout(t.timer); clearTimeout(t.poll?.timer); teams.delete(t.id); dirty = true;
  for (const p of t.members) { p.team = null; send(p, { t: 'left', text }); }
}
function arm(t) { // một bộ đếm duy nhất cho mỗi Team trống
  clearTimeout(t.kill);
  t.kill = setTimeout(() => { if (!t.members.length && teams.get(t.id) === t) drop(t); }, EMPTY_MS);
}
function tally(t) { // biểu quyết xóa Team: server đếm
  const v = t.poll; if (!v || v.passed) return;
  const n = v.voters.size, need = Math.ceil(2 * n / 3), yes = [...v.votes.values()].filter(Boolean).length;
  const all = m => t.members.forEach(p => send(p, m));
  if (yes >= need) { v.passed = true; clearTimeout(v.timer); all({ t: 'poll', state: 'passed', yes, need }); v.timer = setTimeout(() => drop(t, 'Team đã bị xóa theo biểu quyết.'), 3000); }
  else if (yes + n - v.votes.size < need) { clearTimeout(v.timer); t.poll = null; all({ t: 'poll', state: 'failed', yes, need }); }
  else t.members.forEach(p => v.voters.has(p.key) && send(p, { t: 'poll', state: 'open', yes, need, total: n, voted: v.votes.has(p.key) }));
}
function sync(team) {
  const online = new Set(team.members.map(p => p.key));
  const list = [...team.roster].filter(([, r]) => !r.left).map(([k, r]) => ({ name: r.nick, leader: k === team.lead, online: online.has(k) }));
  const players = team.members.map(m => m.nick);
  team.members.forEach((m, i) => send(m, { t: 'team', v: 4, list, lead: m.key === team.lead, colors: team.members.map(p => p.color), id: team.id, name: team.name,
    max: team.max, started: team.started, players, pids: team.members.map(p => p.pid), you: i }));
}
// Máy tính toán thế giới: chọn theo ai đang chạy game và còn sống, KHÔNG theo chủ phòng
function pickAuth(t) {
  const now = Date.now(), fresh = p => p.pos && now - p.seen < 1000, live = p => fresh(p) && p.pos.hp > 0;
  const cur = t.members.find(p => p.pid === t.auth);
  if (cur && (live(cur) || (fresh(cur) && !t.members.some(live)))) return;
  const pool = [...t.members.slice(1), ...t.members.slice(0, 1)]; // ưu tiên người không phải chủ phòng
  const next = pool.find(live) || pool.find(fresh);
  if (!next || next.pid === t.auth) return;
  t.auth = next.pid;
  t.members.forEach(p => send(p, { t: 'auth', pid: t.auth }));
}
setInterval(() => teams.forEach(t => t.started && pickAuth(t)), 250);
function board(t) { // bảng kết quả + phiếu chơi lại
  const rows = t.members.map(p => ({ pid: p.pid, name: p.nick, vote: !!p.vote, s: p.res || {} }));
  if (!t.members.every(p => p.vote)) { clearTimeout(t.timer); t.timer = null; }
  else if (!t.timer) t.timer = setTimeout(() => restart(t), 3000);
  t.members.forEach(p => send(p, { t: 'board', rows, go: !!t.timer }));
}
function restart(t) {
  t.timer = null;
  if (teams.get(t.id) !== t || !t.members.length || !t.members.every(p => p.vote)) return;
  t.world = null; t.save = null; t.roster.forEach(r => r.save = null); dirty = true; t.auth = null; t.drops.clear();
  t.members.forEach(p => { p.vote = false; p.res = null; send(p, { t: 'again' }); });
}
function leave(ws) {
  const team = ws.team; if (!team) return;
  ws.team = null;
  team.members = team.members.filter(m => m !== ws);
  ws.vote = false; ws.res = null;
  if (team.members.length) { sync(team); if (team.started) { pickAuth(team); board(team); } }
  else { clearTimeout(team.timer); team.timer = null; arm(team); }
  tally(team);
}
wss.on('connection', ws => {
  ws.alive = true; ws.pid = ++pid;
  ws.on('pong', () => ws.alive = true);
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m.t !== 'string') return;
    const sec = Date.now() / 1000 | 0; // chống spam: tối đa 200 tin mỗi giây
    if (ws.sec !== sec) { ws.sec = sec; ws.n = 0; }
    if (++ws.n > 200) return;
    if (m.t === 'chat') console.log('[chat] nhận từ', ws.nick, '| team:', ws.team ? ws.team.id : 'KHÔNG CÓ');
    if (m.t === 'ping') return send(ws, { t: 'pong', c: m.c, busy: Math.max(0, Math.round(busy)) });
    const team = ws.team, leader = team && team.members[0] === ws;
    if (m.t === 'create' || m.t === 'join') {
      if (team) return err(ws, 'Hãy rời Team hiện tại trước.');
      ws.nick = clean(m.nick, 16) || 'Người chơi';
      const id = String(m.id || '').toUpperCase();
      if (!/^[A-Z0-9]{1,5}$/.test(id)) return err(ws, 'Team ID gồm 1–5 chữ cái hoặc chữ số.');
      let t = teams.get(id);
      const secret = clean(m.key, 64);
      if (secret.length < 8) return err(ws, 'Thiếu khóa thành viên. Hãy tải lại trang.');
      const key = hash(secret);
      if (m.t === 'create') {
        const name = clean(m.name, 24), max = Number(m.max);
        if (t) return err(ws, 'ID này đã có Team khác dùng.');
        if (!name || !Number.isInteger(max) || max < 1 || max > 8) return err(ws, 'Thiếu tên Team hoặc số người (1–8).');
        teams.set(id, t = { id, name, max, started: false, lead: key, members: [], roster: new Map(), colors: new Map(), drops: new Map(), dropId: 0 });
      } else if (!t) return err(ws, 'Không tìm thấy Team ID này.');
      // đã bắt đầu thì chỉ thành viên cũ (đúng khóa bí mật) được vào; cờ rejoin không có giá trị
      const old = t.roster.get(key);
      if (t.started && !old) return err(ws, 'Team đã bắt đầu, không nhận người mới.');
      ws.key = key;
      t.members = t.members.filter(p => p.key !== key || ((p.team = null), p.terminate(), false));
      if (t.members.length >= t.max) return err(ws, 'Team Full – Team đã đủ người.');
      clearTimeout(t.kill);
      t.roster.set(key, { ...old, nick: ws.nick, left: false }); dirty = true;
      const used = c => t.members.some(p => p.color === COLORS[c]);
      let c = t.colors.get(ws.key);
      if (c === undefined || used(c)) {
        const kept = [...t.colors.values()];
        const all = COLORS.map((_, i) => i);
        c = all.find(i => !used(i) && !kept.includes(i)) ?? all.find(i => !used(i));
        t.colors.set(ws.key, c);
      }
      ws.color = COLORS[c];
      if (ws.key === t.lead) t.members.unshift(ws); else t.members.push(ws); ws.team = t; ws.pos = null; sync(t);
      send(ws, { t: 'restore', me: t.roster.get(key).save || null, world: t.save || null });
      send(ws, { t: 'drops', all: true, list: [...t.drops.values()] });
      if (t.auth) send(ws, { t: 'auth', pid: t.auth });
      tally(t);
      return;
    }
    if (!team) return;
    const others = team.members.filter(p => p !== ws);
    if (m.t === 'chat') {
      const text = clean(m.text, 200), now = Date.now();
      if (!text || now - (ws.said || 0) < 300) return;
      ws.said = now;
      console.log('[chat] phát cho', team.members.length, 'người');
      return team.members.forEach(p => send(p, { t: 'chat', name: ws.nick, text }));
    }
    if (team.started) {
      if ((m.t === 'result' || m.t === 'vote') && ws.pos && ws.pos.hp <= 0) {
        if (m.t === 'result') { const s = m.s || {}; ws.res = {}; for (const k of ['kill', 'dmg', 'item', 'time', 'dist']) ws.res[k] = Number(s[k]) || 0; }
        else if (team.members.every(p => p.pos && p.pos.hp <= 0)) ws.vote = !!m.v;
        return board(team);
      }
      if (m.t === 's') {
        if (![m.x, m.y, m.a, m.hp].every(Number.isFinite) || data.length > 8000) return;
        ws.seen = Date.now(); ws.pos = { x: m.x, y: m.y, foot: m.mode === 'foot', hp: m.hp };
      }
      if (m.t === 'fuel' && !(m.v > 0 && m.v <= 1)) return;
      if ((m.t === 'take' || m.t === 'hit' || m.t === 'open') && ws.pos && ws.pos.hp <= 0) return send(ws, { t: 'nope', id: m.id });
      if (m.t === 'hit' && !(m.d > 0 && m.d <= 1000)) return;
      if (m.t === 's' || m.t === 'fuel') return others.forEach(p => (m.t !== 's' || p.bufferedAmount < 65536) && send(p, { ...m, from: ws.pid, name: ws.nick, color: ws.color }));
      if (m.t === 'drop') {
        const { x, y, it } = m;
        if (!Number.isFinite(x) || !Number.isFinite(y) || !it || typeof it.t !== 'string' || it.t.length > 20) return;
        if (team.drops.size >= 300) { const old = team.drops.keys().next().value; team.drops.delete(old); team.members.forEach(p => send(p, { t: 'gone', id: old })); }
        const d = { id: ++team.dropId, x, y, it };
        team.drops.set(d.id, d);
        return team.members.forEach(p => send(p, { t: 'drops', list: [d] }));
      }
      if (m.t === 'take') { // server xử lý lần lượt nên chỉ một người lấy được
        const d = team.drops.get(m.id);
        if (!d) return;
        const p = ws.pos;
        if (p && p.foot && Math.hypot(p.x - d.x, p.y - d.y) > 200) return send(ws, { t: 'nope', id: d.id });
        team.drops.delete(d.id);
        send(ws, { t: 'took', it: d.it });
        return team.members.forEach(p => send(p, { t: 'gone', id: d.id }));
      }
      if (m.t === 'w' || m.t === 'loot') { // chỉ Leader được quyết định thế giới
        if (ws.pid !== team.auth) return;
        if (m.t === 'w' && m.full !== false) team.world = m; // người vào sau nhận bản đầy đủ
        // máy nhận bị nghẽn: bỏ khung thế giới cũ, trừ khung có sát thương dành cho họ
        return others.forEach(p => (m.t !== 'w' || p.bufferedAmount < 131072 || (m.dmg && m.dmg[p.pid])) && send(p, m));
      }
      if (m.t === 'hit' || m.t === 'open') { const a = team.members.find(p => p.pid === team.auth); return a && send(a, m); }
    }
    if (m.t === 'keep') { // lưu trạng thái người chơi; thế giới chỉ nhận từ máy đang giữ quyền
      const r = team.roster.get(ws.key);
      if (r && m.me) r.save = m.me;
      if (m.world && ws.pid === team.auth) team.save = m.world;
      dirty = true; return;
    }
    if (m.t === 'leave') { // về trang chủ (home) vẫn là thành viên offline; rời Team thì ẩn khỏi danh sách
      const r = team.roster.get(ws.key);
      if (r && !m.home) {
        r.left = true;
        if (team.lead === ws.key) team.lead = [...team.roster].find(([, x]) => !x.left)?.[0] || team.lead;
      }
      dirty = true; leave(ws); return send(ws, { t: 'left' });
    }
    if (m.t === 'start') {
      if (ws.key !== team.lead) return err(ws, 'Chỉ Team Leader làm được việc này.');
      team.started = true; dirty = true; return sync(team);
    }
    if (m.t === 'delvote') {
      if (ws.key !== team.lead) return err(ws, 'Chỉ Team Leader được mở biểu quyết.');
      if (team.poll) return err(ws, 'Đang có một cuộc biểu quyết.');
      const voters = new Set([...team.roster].filter(([, r]) => !r.left).map(([k]) => k));
      team.poll = { voters, votes: new Map(), timer: setTimeout(() => { team.poll = null; team.members.forEach(p => send(p, { t: 'poll', state: 'failed' })); }, 30000) };
      return tally(team);
    }
    if (m.t === 'ballot') {
      const v = team.poll;
      if (v && !v.passed && v.voters.has(ws.key) && !v.votes.has(ws.key)) { v.votes.set(ws.key, m.v === true); tally(team); }
    }
  });
});
setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false; ws.ping();
}), 5000);
setInterval(flush, 3000);
process.on('SIGTERM', async () => { dirty = true; await flush(); process.exit(0); });
load().then(() => web.listen(process.env.PORT || 8080, () => console.log('SOASHH multiplayer server is listening')));
