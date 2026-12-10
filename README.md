# -const express = require('express');
const http = require('http');
const path = require('path');
const { WebSocketServer } = require('ws');

const MEMBERS = ['의주', '후마', '케이', '니콜라스', '유마', '죠', '하루아', '타키', '마키'];
const AGES = ['minor', 'adult']; // 서로 다른 연령대는 절대 연결하지 않음
const MAX_PICKS = 3;
const WAIT_MS = 5000;        // 겹치는 최애가 없으면 이만큼 기다린 뒤 아무나 연결
const REPORT_LIMIT = 3;      // 신고 누적 시 차단
const BAN_MS = 60 * 60 * 1000;

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const users = new Map();      // ws -> user
const blocks = new Map();     // cid -> Set(cid)
const reports = new Map();    // cid -> count
const bans = new Map();       // cid -> until(ms)

const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const blocked = (a, b) =>
  (blocks.get(a.cid) || new Set()).has(b.cid) || (blocks.get(b.cid) || new Set()).has(a.cid);

function clean(s) {
  return s
    .replace(/https?:\/\/\S+|www\.\S+/gi, '[링크 삭제]')
    .replace(/(?:\d[\s.\-]*){8,}/g, '[숫자 삭제]');
}

function broadcastOnline() {
  const n = users.size;
  for (const u of users.values()) send(u.ws, { t: 'online', n });
}

function pair(a, b) {
  a.state = b.state = 'chat';
  a.partner = b; b.partner = a;
  const common = a.picks.filter((p) => b.picks.includes(p));
  send(a.ws, { t: 'matched', common });
  send(b.ws, { t: 'matched', common });
}

function endChat(u, notify = true) {
  const p = u.partner;
  u.partner = null;
  if (p) {
    p.partner = null;
    p.state = 'idle';
    if (notify) send(p.ws, { t: 'partner_left' });
  }
  u.state = 'idle';
}

setInterval(() => {
  const waiting = [...users.values()].filter((u) => u.state === 'wait');
  for (const a of waiting) {
    if (a.state !== 'wait') continue;
    let best = null, bs = -1;
    for (const b of waiting) {
      if (b === a || b.state !== 'wait' || b.age !== a.age || blocked(a, b)) continue;
      const s = a.picks.filter((p) => b.picks.includes(p)).length;
      if (s > bs) { bs = s; best = b; }
    }
    if (!best) continue;
    const noPicks = a.picks.length === 0 && best.picks.length === 0;
    const waited = Date.now() - a.since > WAIT_MS || Date.now() - best.since > WAIT_MS;
    if (bs > 0 || noPicks || waited) pair(a, best);
  }
}, 1000);

wss.on('connection', (ws) => {
  const u = { ws, cid: null, age: null, picks: [], state: 'idle', partner: null, since: 0, lastMsg: 0 };
  users.set(ws, u);
  broadcastOnline();

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    switch (m.t) {
      case 'hello':
        u.cid = String(m.cid || '').slice(0, 64) || Math.random().toString(36).slice(2);
        send(ws, { t: 'online', n: users.size });
        break;
      case 'start': {
        if (!u.cid) return;
        if ((bans.get(u.cid) || 0) > Date.now()) return send(ws, { t: 'banned' });
        if (!AGES.includes(m.age)) return;
        u.age = m.age;
        u.picks = [...new Set(Array.isArray(m.picks) ? m.picks : [])]
          .filter((p) => MEMBERS.includes(p)).slice(0, MAX_PICKS);
        if (u.partner) endChat(u);
        u.state = 'wait';
        u.since = Date.now();
        send(ws, { t: 'waiting' });
        break;
      }
      case 'msg': {
        if (u.state !== 'chat' || !u.partner) return;
        const now = Date.now();
        if (now - u.lastMsg < 300) return;
        u.lastMsg = now;
        const text = clean(String(m.text || '').trim().slice(0, 500));
        if (!text) return;
        send(u.partner.ws, { t: 'msg', text });
        break;
      }
      case 'leave':
        if (u.state === 'wait') u.state = 'idle';
        else endChat(u);
        break;
      case 'block':
      case 'report': {
        const p = u.partner;
        if (!p) return;
        if (!blocks.has(u.cid)) blocks.set(u.cid, new Set());
        blocks.get(u.cid).add(p.cid);
        if (m.t === 'report') {
          const n = (reports.get(p.cid) || 0) + 1;
          reports.set(p.cid, n);
          if (n >= REPORT_LIMIT) {
            bans.set(p.cid, Date.now() + BAN_MS);
            send(p.ws, { t: 'banned' });
          }
        }
        endChat(u);
        send(ws, { t: 'done', what: m.t });
        break;
      }
    }
  });

  ws.on('close', () => {
    if (u.partner) endChat(u);
    users.delete(ws);
    broadcastOnline();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('listening on', PORT));