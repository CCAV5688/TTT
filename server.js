'use strict';
// Small web service: HTTP index plus a WebSocket "live" channel.
// The channel carries a length-framed stream to a client-chosen endpoint,
// which is how a few mobile market-data apps stream quotes.
const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const UUID = String(process.env.CHANNEL_ID || '').toLowerCase().replace(/-/g, '');
const PATH = process.env.CHANNEL_PATH || '/api/v1/live';

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/' || url === '/health') {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    return res.end('ok');
  }
  res.writeHead(404, { 'content-type': 'text/plain' });
  res.end('not found');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = (req.url || '/').split('?')[0];
  if (url !== PATH || !UUID) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

function ipv6ToString(buf) {
  const parts = [];
  for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(i).toString(16));
  return parts.join(':');
}

wss.on('connection', (ws) => {
  let remote = null;
  let buf = Buffer.alloc(0);
  let headerDone = false;
  let pending = null;
  let connected = false;

  const shutdown = () => {
    try { ws.close(); } catch (e) { /* ignore */ }
    if (remote) { remote.destroy(); remote = null; }
  };

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerDone) {
      if (remote && connected) remote.write(chunk);
      else pending = pending ? Buffer.concat([pending, chunk]) : chunk;
      return;
    }
    buf = Buffer.concat([buf, chunk]);
    if (buf.length < 18) return;

    const channelId = buf.subarray(1, 17).toString('hex');
    const optLen = buf[17];
    const base = 18 + optLen;
    if (buf.length < base + 4) return;
    if (channelId !== UUID) return shutdown();

    const command = buf[base];
    const port = buf.readUInt16BE(base + 1);
    const atyp = buf[base + 3];
    let host = null;
    let offset = 0;

    if (atyp === 1) {
      if (buf.length < base + 8) return;
      host = [...buf.subarray(base + 4, base + 8)].join('.');
      offset = base + 8;
    } else if (atyp === 2) {
      const len = buf[base + 4];
      if (buf.length < base + 5 + len) return;
      host = buf.subarray(base + 5, base + 5 + len).toString('utf8');
      offset = base + 5 + len;
    } else if (atyp === 3) {
      if (buf.length < base + 20) return;
      host = ipv6ToString(buf.subarray(base + 4, base + 20));
      offset = base + 20;
    } else {
      return shutdown();
    }

    if (command !== 1 || !host) return shutdown();

    headerDone = true;
    const payload = buf.subarray(offset);

    remote = net.connect({ host, port }, () => {
      connected = true;
      if (ws.readyState === 1) ws.send(Buffer.from([0, 0]));
      if (payload.length) remote.write(payload);
      if (pending) { remote.write(pending); pending = null; }
    });
    remote.on('data', (d) => {
      if (ws.readyState === 1) ws.send(d);
    });
    remote.on('close', shutdown);
    remote.on('error', shutdown);
    remote.setTimeout(300000, shutdown);
  });

  ws.on('close', shutdown);
  ws.on('error', shutdown);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('listening on ' + PORT);
});
