#!/usr/bin/env node
// Slope Walk Sony Head Tracker bridge (zero dependencies)
// Forwards JSON head-tracking telemetry from sony-head-tracker.exe (UDP 127.0.0.1:4243)
// to Slope Walk in the browser over WebSocket (ws://127.0.0.1:4244).
//
// Usage:
//   node tools/headtrack-bridge.mjs                 # default UDP 4243 -> WS 4244
//   node tools/headtrack-bridge.mjs --demo          # synthetic 25 Hz head motion for testing without headset
//   node tools/headtrack-bridge.mjs --udp 4243 --ws 4244

import dgram from 'node:dgram';
import http from 'node:http';
import crypto from 'node:crypto';

const args = process.argv.slice(2);
const argVal = (flag, def) => { const i = args.indexOf(flag); return i >= 0 && args[i + 1] ? +args[i + 1] : def; };
const UDP_PORT = argVal('--udp', 4243);
const WS_PORT = argVal('--ws', 4244);
const DEMO = args.includes('--demo');

const clients = new Set();
let pktCount = 0, lastDevice = null, lastLog = 0;

// Minimal RFC 6455 WebSocket text frame encoder
function wsFrame(text, opcode = 0x81) {
  const payload = Buffer.from(text, 'utf8');
  const len = payload.length;
  let hdr;
  if (len < 126) {
    hdr = Buffer.from([opcode, len]);
  } else if (len < 65536) {
    hdr = Buffer.alloc(4);
    hdr[0] = opcode; hdr[1] = 126; hdr.writeUInt16BE(len, 2);
  } else {
    hdr = Buffer.alloc(10);
    hdr[0] = opcode; hdr[1] = 127; hdr.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([hdr, payload]);
}

function broadcast(text) {
  if (!clients.size) return;
  const buf = wsFrame(text);
  for (const sock of clients) {
    if (sock.destroyed || !sock.writable) { clients.delete(sock); continue; }
    try { sock.write(buf); } catch { clients.delete(sock); }
  }
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
  res.end(JSON.stringify({ ok: true, service: 'slope-walk-headtrack-bridge', udpPort: UDP_PORT, wsPort: WS_PORT, clients: clients.size, packets: pktCount, device: lastDevice, demo: DEMO }));
});

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  sock.setNoDelay(true);
  clients.add(sock);
  console.log(`[ws] Slope Walk connected (${clients.size} client${clients.size === 1 ? '' : 's'})`);

  sock.on('data', chunk => {
    if (!chunk.length) return;
    const op = chunk[0] & 0x0f;
    if (op === 0x8) { clients.delete(sock); sock.end(); }          // close
    else if (op === 0x9) { try { sock.write(Buffer.from([0x8a, 0])); } catch {} }   // ping -> pong
  });
  const drop = () => { if (clients.delete(sock)) console.log(`[ws] Client disconnected (${clients.size} left)`); };
  sock.on('close', drop);
  sock.on('error', drop);
});

server.listen(WS_PORT, '127.0.0.1', () => {
  console.log(`[bridge] WebSocket ready on ws://127.0.0.1:${WS_PORT}`);
  if (DEMO) console.log('[bridge] DEMO mode: streaming synthetic 25 Hz head motion');
  else console.log(`[bridge] Listening for sony-head-tracker JSON on UDP 127.0.0.1:${UDP_PORT}`);
});

if (DEMO) {
  const t0 = Date.now();
  setInterval(() => {
    const t = (Date.now() - t0) / 1000;
    const yaw = Math.sin(t * 0.8) * 35;
    const pitch = Math.sin(t * 0.5) * 14;
    const roll = Math.sin(t * 0.65) * 8;
    pktCount++; lastDevice = 'WH-1000XM5 (Demo)';
    broadcast(JSON.stringify({ version: 2, device: lastDevice, yprDegrees: [yaw, pitch, roll], packetsPerSecond: 25 }));
  }, 40);
} else {
  const udp = dgram.createSocket('udp4');
  udp.on('error', err => console.error('[udp] Error:', err.message));
  udp.on('message', msg => {
    const text = msg.toString('utf8').trim();
    if (!text.startsWith('{')) return;
    pktCount++;
    try {
      const o = JSON.parse(text);
      if (o.device) lastDevice = o.device;
    } catch { return; }
    broadcast(text);
    const now = Date.now();
    if (now - lastLog > 5000) {
      lastLog = now;
      console.log(`[udp] Streaming ${lastDevice || 'headset'} · ${pktCount} packets · ${clients.size} browser client(s)`);
    }
  });
  udp.bind(UDP_PORT, '127.0.0.1');
}
