const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const UUID = (process.env.UUID || '').replace(/-/g, '').toLowerCase();
const WSPATH = process.env.WSPATH || '/ws';

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('ok\n');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname !== WSPATH) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

wss.on('connection', (ws) => {
  let tcp = null;
  let headerDone = false;
  let buffer = Buffer.alloc(0);

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerDone) {
      if (tcp && !tcp.destroyed) tcp.write(chunk);
      return;
    }
    buffer = Buffer.concat([buffer, chunk]);
    // VLESS header: ver(1) uuid(16) addonLen(1) addons cmd(1) port(2) addrType(1) addr
    if (buffer.length < 1 + 16 + 1) return;
    const uuidHex = buffer.subarray(1, 17).toString('hex');
    if (UUID && uuidHex !== UUID) { ws.close(); return; }
    const addonLen = buffer[17];
    const base = 18 + addonLen;
    if (buffer.length < base + 1 + 2 + 1) return;
    const cmd = buffer[base];
    const port = buffer.readUInt16BE(base + 1);
    const addrType = buffer[base + 3];
    let host, addrEnd;
    if (addrType === 1) { // IPv4
      if (buffer.length < base + 4 + 4) return;
      host = Array.from(buffer.subarray(base + 4, base + 8)).join('.');
      addrEnd = base + 8;
    } else if (addrType === 2) { // domain
      if (buffer.length < base + 5) return;
      const len = buffer[base + 4];
      if (buffer.length < base + 5 + len) return;
      host = buffer.subarray(base + 5, base + 5 + len).toString('utf8');
      addrEnd = base + 5 + len;
    } else if (addrType === 3) { // IPv6
      if (buffer.length < base + 4 + 16) return;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(buffer.readUInt16BE(base + 4 + i).toString(16));
      host = parts.join(':');
      addrEnd = base + 20;
    } else { ws.close(); return; }
    if (cmd !== 1) { ws.close(); return; } // TCP only
    headerDone = true;
    const payload = buffer.subarray(addrEnd);
    buffer = Buffer.alloc(0);
    tcp = net.connect(port, host, () => {
      ws.send(Buffer.from([0, 0])); // VLESS response header
      if (payload.length) tcp.write(payload);
    });
    tcp.on('data', (d) => { if (ws.readyState === 1) ws.send(d); });
    tcp.on('error', () => { try { ws.close(); } catch {} });
    tcp.on('close', () => { try { ws.close(); } catch {} });
  });

  ws.on('close', () => { if (tcp) tcp.destroy(); });
  ws.on('error', () => { if (tcp) tcp.destroy(); });
});

server.listen(PORT, () => console.log('listening on ' + PORT));
