#!/usr/bin/env node
/**
 * External WebSocket-lane acceptance check for a REAL running `bell serve --ws-port ...` process.
 *
 * Zero npm dependencies: uses only Node built-ins (node:net, node:crypto). WebSocket
 * framing is a small RFC 6455 client over node:net (client frames masked per RFC 6455 §5.3) so it
 * runs identically on Node 18/20/22/24 without relying on global WebSocket flags.
 *
 * Registration-before-publish is gated without fixed sleeps or /varz (OpsServer is loopback-only
 * inside containers by design): Conn parses frames sequentially per session, so a PING sent AFTER
 * SUB on the same connection is answered by PONG only once that session's SUB has been processed
 * (and Router.Subscribe ran synchronously). Barrier = matching PONG on that session.
 * Environment: BELL_WS_PORT (default 14275), BELL_TCP_PORT (14272), BELL_TOKEN ("")
 */
import net from 'node:net';
import crypto from 'node:crypto';

const WS_PORT = Number(process.env.BELL_WS_PORT ?? 14275);
const TCP_PORT = Number(process.env.BELL_TCP_PORT ?? 14272);
const TOKEN = process.env.BELL_TOKEN ?? '';

const K = {
  HELLO: 0x01, START: 0x02, WELCOME: 0x03, PING: 0x04, PONG: 0x05, CLOSE: 0x06,
  REG: 0x10, SUB: 0x11, UNSUB: 0x12, PUB: 0x13, DELIVER: 0x14,
};

let pass = 0;
function ok(name) { pass++; console.log(`  PASS ${name}`); }
function check(cond, msg) { if (!cond) throw new Error(msg); }

function u16s(str) {
  const b = Buffer.from(str, 'utf8');
  const out = Buffer.alloc(2 + b.length);
  out.writeUInt16LE(b.length, 0);
  b.copy(out, 2);
  return out;
}
function frame(kind, body, flags = 0) {
  const h = Buffer.alloc(8);
  h.writeUInt32LE(body.length + 4, 0);
  h.writeUInt16LE(kind, 4);
  h.writeUInt8(flags, 6);
  h.writeUInt8(0, 7);
  return Buffer.concat([h, body]);
}
function encStart(token) {
  const fixed = Buffer.alloc(8);
  fixed.writeUInt8(1, 0); // protocolVersion = 1
  fixed.writeUInt32LE(0, 4); // caps = 0
  return frame(K.START, Buffer.concat([fixed, u16s('ws-check'), u16s(token), u16s(''), u16s('')]));
}
function encReg(alias, subject) {
  const b = Buffer.alloc(4);
  b.writeUInt32LE(alias, 0);
  return frame(K.REG, Buffer.concat([b, u16s(subject)]));
}
function encSubAlias(sid, alias) {
  const h = Buffer.alloc(16);
  h.writeUInt32LE(sid, 0);
  h.writeUInt32LE(alias, 4);
  h.writeUInt8(1, 12); // subjMode = alias
  return frame(K.SUB, h);
}
function encSubInline(sid, subject, queue = '') {
  const h = Buffer.alloc(16);
  h.writeUInt32LE(sid, 0);
  h.writeUInt8(2, 12); // subjMode = inline
  h.writeUInt8(queue ? 2 : 0, 13);
  return frame(K.SUB, queue ? Buffer.concat([h, u16s(subject), u16s(queue)]) : Buffer.concat([h, u16s(subject)]));
}
function encPubInline(subject, payload, reply = '') {
  const h = Buffer.alloc(12);
  h.writeUInt8(2, 8); // subjMode = inline
  h.writeUInt8(reply ? 2 : 0, 9);
  const p = Buffer.from(payload);
  return frame(K.PUB, Buffer.concat([h, u16s(subject), ...(reply ? [u16s(reply)] : []), p]));
}
function encPing(opaqueBig) {
  const b = Buffer.alloc(8);
  b.writeBigUInt64LE(opaqueBig, 0);
  return frame(K.PING, b);
}
function encUnsub(sid, max = 0) {
  const b = Buffer.alloc(8);
  b.writeUInt32LE(sid, 0);
  b.writeUInt32LE(max, 4);
  return frame(K.UNSUB, b);
}
// Wire note (PROTOCOL.md §3 + Frames.WriteDeliver): both mode bytes sit INSIDE the 16-byte fixed
// header (subjMode at 12, replyMode at 13, u16 reserved at 14). Inline payloads at offset 16 are
// plain u16 length + bytes (no extra mode byte), in subject-then-reply order, then rest = payload.
function readInlineStr(body, pos) {
  const len = body.readUInt16LE(pos);
  pos += 2;
  return { text: body.subarray(pos, pos + len).toString('utf8'), next: pos + len };
}
function parseDeliver(body, aliasMap) {
  const sid = body.readUInt32LE(0);
  const subjMode = body.readUInt8(12);
  const repMode = body.readUInt8(13);
  let pos = 16;
  let subject = '', replyTo = '';
  if (subjMode === 2) { const r = readInlineStr(body, pos); subject = r.text; pos = r.next; }
  else if (subjMode === 1) { subject = aliasMap?.get(body.readUInt32LE(4)) ?? ''; }
  if (repMode === 2) { const r = readInlineStr(body, pos); replyTo = r.text; pos = r.next; }
  return { sid, subject, replyTo, payload: Buffer.from(body.subarray(pos)) };
}

/** Minimal RFC 6455 client over a TCP socket — stream-safe (TCP chunks != WS frames). */
class RawWs {
  constructor() {
    this.rx = Buffer.alloc(0);
    this.bwpChunks = [];
    this.subProtocol = '';
  }
  async connect(port, path = '/bwp', subprotocol = 'bwp') {
    this.sock = net.createConnection({ host: '127.0.0.1', port });
    await new Promise((res, rej) => { this.sock.once('connect', res); this.sock.once('error', rej); });
    this.sock.setNoDelay(true);
    this.sock.on('error', (e) => { this.transportError = e; });
    this.sock.on('close', () => { this.wsClosed = true; });

    const key = crypto.randomBytes(16).toString('base64');
    const expectedAccept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
    const protoLine = subprotocol ? `Sec-WebSocket-Protocol: ${subprotocol}\r\n` : '';
    this.sock.write(
      `GET ${path} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n` +
      `Sec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n${protoLine}\r\n`,
    );

    let headBuf = Buffer.alloc(0);
    const onDataHttp = (chunk) => {
      headBuf = Buffer.concat([headBuf, chunk]);
      const end = headBuf.indexOf('\r\n\r\n');
      if (end < 0) return;
      this.sock.off('data', onDataHttp);
      const head = headBuf.subarray(0, end).toString('latin1');
      const lines = head.split('\r\n');
      const status = Number(lines[0].split(' ')[1]);
      const headers = {};
      for (const l of lines.slice(1)) {
        const i = l.indexOf(':');
        if (i > 0) headers[l.slice(0, i).toLowerCase()] = l.slice(i + 1).trim();
      }
      if (status !== 101 || headers['sec-websocket-accept'] !== expectedAccept) {
        this.httpError = `upgrade failed: HTTP ${status}, accept=${headers['sec-websocket-accept']}`;
      }
      this.subProtocol = headers['sec-websocket-protocol'] ?? '';
      const leftover = headBuf.subarray(end + 4);
      this.sock.on('data', (d) => { this.onRawTcp(d); });
      this.doneHttp();
      if (leftover.length > 0) this.onRawTcp(leftover);
    };
    this.httpReady = new Promise((res) => { this.doneHttp = res; });
    this.sock.on('data', onDataHttp);
    await this.httpReady;
    if (this.httpError) throw new Error(this.httpError);
    return this;
  }

  onRawTcp(d) {
    this.rx = Buffer.concat([this.rx, d]);
    this.drainWs();
  }

  drainWs() {
    while (true) {
      if (this.rx.length < 2) return;
      const b0 = this.rx[0], b1 = this.rx[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let off = 2;
      if (len === 126) {
        if (this.rx.length < 4) return;
        len = this.rx.readUInt16BE(2);
        off = 4;
      } else if (len === 127) {
        if (this.rx.length < 10) return;
        const big = this.rx.readBigUInt64BE(2);
        if (big > 64n * 1024n * 1024n) throw new Error('WS frame too large in test parser');
        len = Number(big);
        off = 10;
      }
      if (masked) off += 4;
      if (this.rx.length < off + len) return;
      const payload = Buffer.from(this.rx.subarray(off, off + len));
      if (masked) {
        const m = this.rx.subarray(off - 4, off);
        for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3];
      }
      this.rx = this.rx.subarray(off + len);
      if (opcode === 0x2 || opcode === 0x1 || opcode === 0x0) {
        this.fragOpcode = this.fragOpcode || opcode;
        this.frag = Buffer.concat([this.frag ?? Buffer.alloc(0), payload]);
        if (fin) {
          const whole = this.frag;
          const kindOp = this.fragOpcode;
          this.frag = null; this.fragOpcode = 0;
          if (kindOp === 0x2) this.bwpChunks.push(whole);
          else if (this.onTextFrame) this.onTextFrame(whole.toString('utf8'));
        }
      } else if (opcode === 0x8) {
        this.closeCode = payload.length >= 2 ? payload.readUInt16BE(0) : 1005;
        this.wsClosed = true;
        try { this.sendWsFrame(payload, 0x8); } catch {}
        this.sock.end();
      } else if (opcode === 0x9) {
        this.sendWsFrame(payload, 0xA);
      }
    }
  }

  sendWsFrame(payload, opcode = 0x2) {
    const len = payload.length;
    const mask = crypto.randomBytes(4);
    let head;
    if (len < 126) {
      head = Buffer.alloc(2);
      head[1] = 0x80 | len;
    } else if (len <= 65535) {
      head = Buffer.alloc(4);
      head[1] = 0x80 | 126;
      head.writeUInt16BE(len, 2);
    } else {
      head = Buffer.alloc(10);
      head[1] = 0x80 | 127;
      head.writeBigUInt64BE(BigInt(len), 2);
    }
    head[0] = 0x80 | opcode;
    const body = Buffer.alloc(len);
    for (let i = 0; i < len; i++) body[i] = payload[i] ^ mask[i & 3];
    this.sock.write(Buffer.concat([head, mask, body]));
  }

  writeBwp(buf) { this.sendWsFrame(buf, 0x2); }
  drainBwp() { const c = this.bwpChunks; this.bwpChunks = []; return c; }
  close() { try { this.sock.end(); } catch {} }
}

class TcpRaw {
  constructor() { this.chunks = []; }
  async connect(port) {
    this.sock = net.createConnection({ host: '127.0.0.1', port });
    await new Promise((res, rej) => { this.sock.once('connect', res); this.sock.once('error', rej); });
    this.sock.setNoDelay(true);
    this.sock.on('error', (e) => { this.transportError = e; });
    this.sock.on('data', (d) => this.chunks.push(d));
    return this;
  }
  writeBwp(b) { this.sock.write(b); }
  drainBwp() { const c = this.chunks; this.chunks = []; return c; }
  close() { try { this.sock.end(); } catch {} }
}

class BwpSession {
  constructor(transport) {
    this.t = transport;
    this.stream = Buffer.alloc(0);
    this.frames = [];
    this.waiters = [];
    this.aliasMap = new Map();
    this.pumpTimer = setInterval(() => this.pump(), 2);
  }
  pump() {
    for (const c of this.t.drainBwp()) this.stream = Buffer.concat([this.stream, c]);
    while (this.stream.length >= 8) {
      const fl = this.stream.readUInt32LE(0);
      if (fl < 4 || fl > (1 << 21)) throw new Error(`bad BWP frameLen ${fl}`);
      if (this.stream.length < 4 + fl) return;
      const kind = this.stream.readUInt16LE(4);
      const body = Buffer.from(this.stream.subarray(8, 4 + fl));
      this.stream = this.stream.subarray(4 + fl);
      if (kind === K.REG) {
        const a = body.readUInt32LE(0);
        const r = readInlineStr(body, 4);
        this.aliasMap.set(a, r.text);
        continue;
      }
      if (kind === K.PING) {
        this.t.writeBwp(frame(K.PONG, body));
        continue;
      }
      const item = { kind, body };
      const wi = this.waiters.findIndex((w) => w.pred(item));
      if (wi >= 0) {
        const w = this.waiters.splice(wi, 1)[0];
        clearTimeout(w.timer);
        w.resolve(item);
      } else {
        this.frames.push(item);
      }
    }
  }
  async waitFor(pred, what, ms = 8000) {
    this.pump();
    const i = this.frames.findIndex(pred);
    if (i >= 0) return this.frames.splice(i, 1)[0];
    return new Promise((resolve, reject) => {
      const w = { pred, resolve: null, timer: null };
      w.resolve = (v) => { clearTimeout(w.timer); resolve(v); };
      w.timer = setTimeout(() => {
        const idx = this.waiters.indexOf(w);
        if (idx >= 0) this.waiters.splice(idx, 1);
        reject(new Error(`timeout waiting for ${what}`));
      }, ms);
      this.waiters.push(w);
    });
  }
  async barrier() {
    // Send PING with unique opaque on this session AFTER prior SUB/PUB frames on same connection;
    // ordered session parse guarantees all earlier frames on this session were handled before PONG.
    const op = BigInt(Date.now()) ^ (this.nextOp ??= 0x1234000000000000n);
    this.nextOp = op + 0x100000000n;
    this.t.writeBwp(encPing(op));
    await this.waitFor((f) => f.kind === K.PONG && f.body.readBigUInt64LE(0) === op, 'barrier PONG', 10000);
  }
  async handshake() {
    await this.waitFor((f) => f.kind === K.HELLO, 'HELLO');
    this.t.writeBwp(encStart(TOKEN));
    await this.waitFor((f) => f.kind === K.WELCOME, 'WELCOME');
  }
  nextDeliver(sid, ms = 8000) {
    return this.waitFor((f) => f.kind === K.DELIVER && (sid === undefined || parseDeliver(f.body, this.aliasMap).sid === sid),
      `DELIVER sid=${sid ?? '*'}`, ms).then((f) => parseDeliver(f.body, this.aliasMap));
  }
  drainDeliveries() {
    this.pump();
    const out = [];
    const keep = [];
    for (const f of this.frames) {
      if (f.kind === K.DELIVER) out.push(parseDeliver(f.body, this.aliasMap));
      else keep.push(f);
    }
    this.frames = keep;
    return out;
  }
  close() { clearInterval(this.pumpTimer); this.t.close(); }
}

async function connectWs(subprotocol = 'bwp') {
  const raw = await new RawWs().connect(WS_PORT, '/bwp', subprotocol);
  const s = new BwpSession(raw);
  await s.handshake();
  return s;
}
async function connectTcp() {
  const raw = await new TcpRaw().connect(TCP_PORT);
  const s = new BwpSession(raw);
  await s.handshake();
  return s;
}

const sessions = [];
try {

  // 1. Auth token over START.token (AUTH_FAILED close on wrong token when broker enforces --token).
  if (TOKEN) {
    const raw = await new RawWs().connect(WS_PORT);
    const bad = new BwpSession(raw);
    await bad.waitFor((f) => f.kind === K.HELLO, 'HELLO for bad-token client');
    bad.t.writeBwp(encStart('definitely-wrong-token'));
    const c = await bad.waitFor((f) => f.kind === K.CLOSE, 'CLOSE on bad token');
    check(c.body.readUInt16LE(0) === 2, `expected CLOSE AUTH_FAILED(2), got ${c.body.readUInt16LE(0)}`);
    bad.close();
    ok('wrong START token over WS closes with AUTH_FAILED(2)');
  }

  // 2. WS -> WS pub/sub with REG alias + wildcards, subprotocol present vs absent.
  const subA = await connectWs('bwp');
  const pubA = await connectWs(null);
  sessions.push(subA, pubA);
  check(subA.t.subProtocol === 'bwp' && pubA.t.subProtocol === '',
    'subprotocol bwp echoed when offered and omitted when not offered');

  subA.t.writeBwp(encReg(1, 'orders.*'));
  subA.t.writeBwp(encSubAlias(1, 1));
  subA.t.writeBwp(encSubInline(2, 'metrics.>'));
  await subA.barrier(); // SUBs on subA processed before this PONG

  await pubA.t.writeBwp(encPubInline('orders.eu', Buffer.from('o-eu')));
  const d1 = await subA.nextDeliver(1);
  check(d1.subject === 'orders.eu' && d1.payload.toString() === 'o-eu', 'orders.* subject/payload');

  // Truth table for orders.* (exactly one token after prefix):
  //   orders.eu       -> match (d1 above)
  //   orders          -> NO match (only 1 token total)
  //   orders.eu.f1    -> NO match (3 tokens — that is > territory, not *)
  //   orders.us       -> match (sentinel)
  // Per-subscription FIFO order guarantees that receiving orders.us NEXT on sid 1 proves
  // neither 'orders' nor 'orders.eu.f1' was delivered on sid 1 (no sleeps needed to prove absence).
  await pubA.t.writeBwp(encPubInline('orders', Buffer.from('bare-no-match')));
  await pubA.t.writeBwp(encPubInline('orders.eu.f1', Buffer.from('deep-3-tokens')));
  await pubA.t.writeBwp(encPubInline('metrics.host.cpu', Buffer.from('m-cpu')));
  await pubA.t.writeBwp(encPubInline('orders.us', Buffer.from('sentinel-us')));
  const d2 = await subA.nextDeliver(1);
  check(d2.subject === 'orders.us' && d2.payload.toString() === 'sentinel-us',
    `orders.* wildcard over/under-matched: expected next sid-1 delivery orders.us, got ${d2.subject}`);
  const d3 = await subA.nextDeliver(2);
  check(d3.subject === 'metrics.host.cpu' && d3.payload.toString() === 'm-cpu', 'metrics.> delivery');
  ok('WS -> WS pub/sub with REG alias hot path and exact * / > wildcard semantics');

  subA.t.writeBwp(encPing(0xdeadbeefcafebaben));
  const pong = await subA.waitFor((f) => f.kind === K.PONG, 'PONG');
  check(pong.body.readBigUInt64LE(0) === 0xdeadbeefcafebaben, 'PONG opaque mismatch');
  ok('BWP PING/PONG over WebSocket echoes opaque unchanged');

  // 3. Cross-transport TCP <-> WS and request/reply.
  const tcp = await connectTcp();
  sessions.push(tcp);
  tcp.t.writeBwp(encSubInline(1, 'to.tcp'));
  await tcp.barrier();
  await pubA.t.writeBwp(encPubInline('to.tcp', Buffer.from('ws-to-tcp')));
  const td = await tcp.nextDeliver(1);
  check(td.subject === 'to.tcp' && td.payload.toString() === 'ws-to-tcp', 'WS -> TCP delivery');
  ok('TCP subscriber receives WS publish across transports');

  tcp.t.writeBwp(encSubInline(2, 'svc.add'));
  pubA.t.writeBwp(encSubInline(9, '_INBOX.ws.check.1'));
  await tcp.barrier();
  await pubA.barrier();

  const responder = setInterval(() => {
    tcp.pump();
    const idx = tcp.frames.findIndex((f) => f.kind === K.DELIVER && parseDeliver(f.body, tcp.aliasMap).subject === 'svc.add');
    if (idx >= 0) {
      const m = parseDeliver(tcp.frames.splice(idx, 1)[0].body);
      tcp.t.writeBwp(encPubInline(m.replyTo, Buffer.from(String(Number(m.payload.toString()) * 2))));
    }
  }, 4);
  try {
    await pubA.t.writeBwp(encPubInline('svc.add', Buffer.from('21'), '_INBOX.ws.check.1'));
    const reply = await pubA.nextDeliver(9);
    check(reply.payload.toString() === '42', `expected 42, got ${reply.payload.toString()}`);
  } finally {
    clearInterval(responder);
  }
  pubA.t.writeBwp(encUnsub(9, 0));
  await pubA.barrier();
  ok('Request/reply: WS caller -> TCP responder -> WS caller');

  // 4. Queue group shared between TCP and WS: conservation + both members serve.
  const qWs = await connectWs();
  sessions.push(qWs);
  qWs.t.writeBwp(encSubInline(1, 'q.shared', 'workers'));
  tcp.t.writeBwp(encSubInline(3, 'q.shared', 'workers'));
  await qWs.barrier();
  await tcp.barrier();

  for (let i = 0; i < 30; i++) pubA.t.writeBwp(encPubInline('q.shared', Buffer.from('job-' + i)));
  let wsGot = 0, tcpGot = 0;
  const start = Date.now();
  while (Date.now() - start < 8000) {
    await new Promise((r) => setTimeout(r, 40));
    wsGot += qWs.drainDeliveries().length;
    tcp.pump();
    tcpGot = tcp.frames.filter((f) => f.kind === K.DELIVER && parseDeliver(f.body, tcp.aliasMap).sid === 3).length;
    if (wsGot + tcpGot === 30) break;
  }
  await new Promise((r) => setTimeout(r, 200)); // settle window: exact count must not overshoot
  wsGot += qWs.drainDeliveries().length;
  tcp.pump();
  tcpGot = tcp.frames.filter((f) => f.kind === K.DELIVER && parseDeliver(f.body, tcp.aliasMap).sid === 3).length;
  check(wsGot + tcpGot === 30, `queue conservation failed: tcp=${tcpGot} ws=${wsGot} sum=${wsGot + tcpGot}`);
  check(wsGot > 0 && tcpGot > 0, `queue members did not share: tcp=${tcpGot} ws=${wsGot}`);
  ok(`Queue group across TCP & WS conserved 30 messages (tcp=${tcpGot}, ws=${wsGot})`);

  // 5. Clean disconnects (wrapper asserts /varz ws_clients==0, subscriptions baseline and zero pool/error deltas).
  for (const s of sessions) s.close();
  ok('all test sessions closed cleanly (teardown counters asserted by wrapper)');

  console.log(`WS-CHECK PASS: ${pass} checks passed`);
  process.exit(0);
} catch (e) {
  for (const s of sessions) s.close();
  console.error('WS-CHECK FAIL:', e.message ?? e);
  for (let i = 0; i < sessions.length; i++) console.error('  sess', i, 'queued:', sessions[i].frames.map(f => f.kind + ':' + f.body.toString('hex')));
  process.exit(1);
}
