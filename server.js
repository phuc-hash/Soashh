// Server Dusty Mile – bản 5. Chạy: npm install && npm start
const fs = require('fs'), crypto = require('crypto');
const http = require('http'), { WebSocketServer } = require('ws');
const web = http.createServer((q, r) => {
  if (q.url === '/health' || q.url === '/') {
    r.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'access-control-allow-origin': '*' });
    return r.end(JSON.stringify({ ok: true, tet: tetOn(), storage: RURL ? (ready ? 'redis' : 'redis-loi') : 'file-tam', teams: teams.size, service: 'SOASHH multiplayer', websocket: true }));
  }
  r.writeHead(404, { 'content-type': 'application/json; charset=utf-8' });
  r.end(JSON.stringify({ error: 'Not found' }));
});
const wss = new WebSocketServer({ server: web, maxPayload: 65536 });
let pid = 0;
const COLORS = ['#4f9bd9', '#e0554a', '#55b96a', '#e6b32e', '#a875d6', '#36c2bd', '#ef83b5', '#f08a3c'];
const teams = new Map(); // ID -> {id,name,max,started,members:[ws]}; người đầu tiên là Leader
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const relay = (list, m, max, keep) => { const j = JSON.stringify(m); for (const p of list) if (p.readyState === 1 && (p.bufferedAmount < max || keep?.(p))) p.send(j); }; // mã hóa 1 lần cho cả Team
const err = (ws, text) => send(ws, { t: 'error', text });
let busy = 0, tick = Date.now(); // độ trễ xử lý của server (ms)
setInterval(() => { const n = Date.now(); busy = Math.max(n - tick - 500, busy * 0.8); tick = n; }, 500);
const clean = (s, n) => String(s || '').trim().slice(0, n);

// Sự kiện Tết 2027: tính theo giờ server (giờ Việt Nam)
const TET_START = Date.parse(process.env.TET_START || '2027-01-01T00:00:00+07:00'), TET_END = Date.parse(process.env.TET_END || '2027-03-01T00:00:00+07:00');
const tetOn = () => Date.now() >= TET_START && Date.now() < TET_END;
const TET_ITEMS = ['banhchung', 'fwgun', 'lixi', 'fwN', 'fwW'];
const ALL = [{t:'coin'},{t:'water',sips:3},{t:'rice'},{t:'drum',bites:3},{t:'torch',on:false},{t:'axe'},{t:'knife'},{t:'bat'},{t:'bow'},{t:'arrow'},{t:'star'},{t:'fuel',l:15},{t:'spear'},{t:'xbow'},{t:'pistol',mag:0,type:'ammoA'},{t:'ak',mag:0,type:'ammoC'},{t:'ammoA'},{t:'ammoB'},{t:'ammoC'},{t:'ammoD'},{t:'band'},{t:'shield',hp:6},{t:'kit',uses:2},{t:'repair'},{t:'pSpd'},{t:'pDmg'},{t:'pHeal'},{t:'pNight'},{t:'sword'},{t:'shovel'},{t:'banhchung',bites:6},{t:'fwgun'},{t:'fwN'},{t:'fwW'}];
const EMPTY_MS = +process.env.EMPTY_MS || 30000;
const { UPSTASH_REDIS_REST_URL: RURL, UPSTASH_REDIS_REST_TOKEN: RTOK, DATA_FILE = 'teams.json' } = process.env;
const hash = k => crypto.createHash('sha256').update(k).digest('hex'); // không lưu khóa gốc
let dirty = false, ready = false; // chưa đọc được dữ liệu cũ thì không ghi đè
const RESTORE_MS = +process.env.RESTORE_MS || 600000;
const redis = async cmd => {
  const j = await (await fetch(RURL, { method: 'POST', headers: { authorization: 'Bearer ' + RTOK }, body: JSON.stringify(cmd) })).json();
  if (j.error) throw Error(j.error);
  return j.result;
};
const dump = () => JSON.stringify([...teams.values()].map(t => ({ id: t.id, name: t.name, max: t.max, started: t.started, lead: t.lead,
  roster: [...t.roster], drops: [...t.drops], dropId: t.dropId, save: t.save })));
async function flush() {
  if (!dirty || !ready) return; dirty = false;
  try { if (RURL) await redis(['SET', 'soashh', dump()]); else fs.writeFileSync(DATA_FILE, dump()); }
  catch (e) { dirty = true; console.error('Lưu thất bại:', e.message); }
}
async function load() {
  let raw = null;
  try { raw = RURL ? await redis(['GET', 'soashh']) : fs.existsSync(DATA_FILE) ? fs.readFileSync(DATA_FILE, 'utf8') : null; }
  catch (e) { console.error('Không đọc được dữ liệu, thử lại:', e.message); return setTimeout(load, 5000); }
  for (const d of JSON.parse(raw || '[]')) { if (teams.has(d.id)) continue; const t = { ...d, members: [], roster: new Map(d.roster), drops: new Map(d.drops), colors: new Map() }; teams.set(t.id, t); arm(t, RESTORE_MS); }
  ready = true;
}
function drop(t, text) { // xóa hẳn Team
  clearTimeout(t.kill); clearTimeout(t.timer); clearTimeout(t.poll?.timer); teams.delete(t.id); dirty = true;
  for (const p of t.members) { p.team = null; send(p, { t: 'left', text }); }
}
function arm(t, ms = EMPTY_MS) { // một bộ đếm duy nhất cho mỗi Team trống
  clearTimeout(t.kill);
  t.kill = setTimeout(() => { if (!t.members.length && teams.get(t.id) === t) drop(t); }, ms);
}
function tally(t) { // biểu quyết xóa Team: server đếm
  const v = t.poll; if (!v || v.passed) return;
  const n = v.voters.size, need = Math.ceil(2 * n / 3), yes = [...v.votes.values()].filter(Boolean).length;
  const all = m => t.members.forEach(p => send(p, m));
  if (yes >= need) { v.passed = true; clearTimeout(v.timer); all({ t: 'poll', state: 'passed', yes, need }); v.timer = setTimeout(() => drop(t, 'Team đã bị xóa theo biểu quyết.'), 3000); }
  else if (yes + n - v.votes.size < need) { clearTimeout(v.timer); t.poll = null; all({ t: 'poll', state: 'failed', yes, need }); }
  else t.members.forEach(p => v.voters.has(p.key) && send(p, { t: 'poll', state: 'open', yes, need, total: n, ms: v.end - Date.now(), voted: v.votes.has(p.key) }));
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
  t.counts = {}; t.opened = []; t.world = null; t.save = null; t.roster.forEach(r => r.save = null); dirty = true; t.auth = null; t.drops.clear();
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
  ws.miss = 0; ws.pid = ++pid;
  ws.on('pong', () => ws.miss = 0);
  ws.on('message', () => ws.miss = 0);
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
      if (m.t === 'join' && !t) return err(ws, 'Không tìm thấy Team ID này.');
      const list = (Array.isArray(m.keys) ? m.keys : []).slice(0, 12).concat(m.newKey).map(k => clean(k, 64)).filter(k => k.length >= 16);
      const mine = clean(m.mine, 64), fresh = clean(m.newKey, 64);
      if (fresh.length < 16) return err(ws, 'Bản game đã cũ. Hãy dùng file HTML mới.');
      const busyKey = k => !!t && t.members.some(p => p.key === hash(k));
      let secret = m.t === 'create' ? list[0] : mine && t.roster.has(hash(mine)) ? mine : list.find(k => t.roster.has(hash(k)) && !busyKey(k));
      if (!secret && !t.started) secret = list.find(k => !busyKey(k));
      if (!secret) return send(ws, { t: 'error', code: 'needkey', text: 'Team đã bắt đầu, không nhận người mới.' });
      const key = hash(secret);
      if (m.t === 'create') {
        const name = clean(m.name, 24), max = Number(m.max);
        if (t) return err(ws, 'ID này đã có Team khác dùng.');
        if (!name || !Number.isInteger(max) || max < 1 || max > 8) return err(ws, 'Thiếu tên Team hoặc số người (1–8).');
        teams.set(id, t = { id, name, max, started: false, lead: key, members: [], roster: new Map(), colors: new Map(), drops: new Map(), dropId: 0 });
      }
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
      if (ws.key === t.lead) t.members.unshift(ws); else t.members.push(ws); ws.team = t; ws.pos = null; send(ws, { t: 'mykey', id, key: secret }); sync(t);
      send(ws, { t: 'event', tet: tetOn() }); send(ws, { t: 'restore', me: t.roster.get(key).save || null, world: t.save || null });
      send(ws, { t: 'drops', all: true, list: [...t.drops.values()] });
      if (t.auth) send(ws, { t: 'auth', pid: t.auth });
      const rr = t.roster.get(key);
      for (; rr.gifts > 0; rr.gifts--) send(ws, { t: 'gift' });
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
      if (m.t === 's' || m.t === 'fuel') return relay(others, { ...m, from: ws.pid, name: ws.nick, color: ws.color }, m.t === 's' ? 65536 : Infinity);
      const me = team.roster.get(ws.key);
      if (m.t === 'tet') { // mỗi rương Tết chỉ phát lì xì toàn server đúng 1 lần
        if (!tetOn() || ws.pid !== team.auth || !Number.isInteger(m.id)) return;
        team.opened = team.opened || [];
        if (team.opened.includes(m.id)) return;
        team.opened.push(m.id); dirty = true;
        for (const [k, r] of team.roster) { // mọi thành viên Team: online nhận ngay, offline nhận khi vào lại
          if (r.left) continue;
          const p = team.members.find(x => x.key === k);
          if (p) send(p, { t: 'gift' }); else r.gifts = (r.gifts || 0) + 1;
        }
        return;
      }
      if (m.t === 'lixi') { // server quyết định thưởng; gửi lại cùng mã thì nhận lại đúng kết quả cũ
        const id = String(m.id || '').slice(0, 32);
        if (!me || !id) return;
        me.prizes = me.prizes || {};
        if (!me.prizes[id]) {
          if (!tetOn() || Date.now() - (ws.gacha || 0) < 2500) return send(ws, { t: 'prize', id, it: null });
          ws.gacha = Date.now();
          me.prizes[id] = { ...ALL[crypto.randomInt(ALL.length)], n: 1 }; // 100% là vật phẩm, không còn ra lì xì
          for (const k of Object.keys(me.prizes).slice(0, -20)) delete me.prizes[k];
          dirty = true;
        }
        return send(ws, { t: 'prize', id, it: me.prizes[id] });
      }
      if (m.t === 'count') { // số món của rương thường do server quyết định: 60% 3 món, 40% 2 món
        if (ws.pid !== team.auth || !Number.isInteger(m.id)) return;
        team.counts = team.counts || {};
        const n = team.counts[m.id] ??= crypto.randomInt(100) < 60 ? 3 : 2;
        return send(ws, { t: 'count', id: m.id, n });
      }
      if (m.t === 'boom') return others.forEach(p => send(p, { t: 'boom', x: +m.x || 0, y: +m.y || 0, k: String(m.k).slice(0, 5) }));
      if (m.t === 'drop') {
        if (m.it && TET_ITEMS.includes(m.it.t) && !tetOn()) return;
        if (m.it?.t === 'lixi' && m.own && me) me.lixi = Math.max(0, (me.lixi || 0) - (m.it.n || 1));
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
        if (d.it.t === 'lixi' && me) me.lixi = (me.lixi || 0) + Math.min(99, d.it.n || 1);
        send(ws, { t: 'took', it: d.it });
        return team.members.forEach(p => send(p, { t: 'gone', id: d.id }));
      }
      if (m.t === 'w' || m.t === 'loot') { // chỉ Leader được quyết định thế giới
        if (ws.pid !== team.auth) return;
        if (m.t === 'w' && m.full !== false) team.world = m; // người vào sau nhận bản đầy đủ
        // máy nhận bị nghẽn: bỏ khung thế giới cũ, trừ khung có sát thương dành cho họ
        return relay(others, m, m.t === 'w' ? 131072 : Infinity, p => m.dmg && m.dmg[p.pid]);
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
      if (!m.home && team.poll?.voters.has(ws.key) && !team.poll.votes.has(ws.key)) team.poll.votes.set(ws.key, false);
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
      team.poll = { voters, votes: new Map(), end: Date.now() + 30000, timer: setTimeout(() => { team.poll = null; team.members.forEach(p => send(p, { t: 'poll', state: 'failed' })); }, 30000) };
      return tally(team);
    }
    if (m.t === 'ballot') {
      const v = team.poll;
      if (v && !v.passed && v.voters.has(ws.key) && !v.votes.has(ws.key)) { v.votes.set(ws.key, m.v === true); tally(team); }
    }
  });
});
setInterval(() => wss.clients.forEach(ws => {
  if (ws.miss >= 4) return ws.terminate(); // mạng yếu: chờ khoảng 20 giây rồi mới ngắt
  ws.miss++; ws.ping();
}), 5000);
let wasTet = tetOn();
setInterval(() => {
  const on = tetOn();
  teams.forEach(t => {
    if (!on) for (const [id, d] of t.drops) if (TET_ITEMS.includes(d.it.t)) { t.drops.delete(id); dirty = true; t.members.forEach(p => send(p, { t: 'gone', id })); }
    if (on !== wasTet) t.members.forEach(p => send(p, { t: 'event', tet: on }));
  });
  wasTet = on;
}, 2000);
setInterval(flush, 3000);
process.on('SIGTERM', async () => { dirty = true; await flush(); process.exit(0); });
load().then(() => web.listen(process.env.PORT || 8080, () => console.log('SOASHH multiplayer server is listening')));
```[cite: 3]

### Lưu ý khi deploy
* Sau khi dán đè vào `server.js`, chạy `node --check server.js` rồi commit & push lên Render.
* Trong `server.js` vẫn có `if (t) return err(ws, 'ID này đã có Team khác dùng.');` cho nhánh `create` nên tạo phòng trùng ID vẫn báo lỗi bình thường[cite: 3].
