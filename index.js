const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');
const UUID = process.env.UUID || '';
const uuidBuf = Buffer.from(UUID.replace(/-/g, ''), 'hex');
const server = http.createServer((req, res) => { res.writeHead(200, {'content-type':'text/plain'}); res.end('ok'); });
const wss = new WebSocketServer({ server });
wss.on('connection', (ws) => {
  let conn = null, authed = false;
  const queue = [];
  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!authed) {
      try {
        if (buf[0] !== 0) return ws.close();
        if (!buf.slice(1, 17).equals(uuidBuf)) return ws.close();
        let off = 17; off += 1 + buf[off];
        const cmd = buf[off]; off += 1;
        if (cmd !== 1) return ws.close();
        const port = buf.readUInt16BE(off); off += 2;
        const atype = buf[off]; off += 1;
        let host = '';
        if (atype === 1) { host = [...buf.slice(off, off + 4)].join('.'); off += 4; }
        else if (atype === 2) { const len = buf[off]; off += 1; host = buf.slice(off, off + len).toString(); off += len; }
        else if (atype === 3) { const p = []; for (let i = 0; i < 8; i++) p.push(buf.readUInt16BE(off + i * 2).toString(16)); host = p.join(':'); off += 16; }
        else return ws.close();
        conn = net.connect(port, host, () => {
          ws.send(Buffer.from([0, 0]));
          const payload = buf.slice(off);
          if (payload.length) conn.write(payload);
          for (const q of queue) conn.write(q);
          queue.length = 0;
        });
        authed = true;
        conn.on('data', (d) => { if (ws.readyState === 1) ws.send(d); });
        conn.on('close', () => { try { ws.close(); } catch {} });
        conn.on('error', () => { try { ws.close(); } catch {} });
      } catch { try { ws.close(); } catch {} }
    } else if (conn && conn.writable && !conn.connecting) conn.write(buf);
    else queue.push(buf);
  });
  ws.on('close', () => { try { conn && conn.destroy(); } catch {} });
});
server.listen(process.env.PORT || 3000);
