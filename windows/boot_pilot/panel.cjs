'use strict';
// Local pilot only. No dynamic destinations, external dependencies or access logs.
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const host = '127.0.0.1';
const port = Number(process.argv[2]);
const api = Number(process.env.BACKEND_PORT);
const sim = Number(process.env.SIM_PORT);
const dist = path.join(__dirname, 'panel', 'dist');
const files = new Map([['/', ['text/html; charset=utf-8', fs.readFileSync(path.join(dist, 'index.html'))]]]);
files.set('/index.html', files.get('/'));
const types = {'.js':'application/javascript', '.css':'text/css', '.svg':'image/svg+xml',
  '.png':'image/png', '.woff2':'font/woff2', '.webp':'image/webp'};
for (const name of fs.readdirSync(path.join(dist, 'assets'))) {
  const type = types[path.extname(name)];
  if (type) files.set('/assets/' + name, [type, fs.readFileSync(path.join(dist, 'assets', name))]);
}
function local(req) {
  return [host + ':' + port, 'localhost:' + port].includes(req.headers.host) &&
    (!req.headers.origin || req.headers.origin === 'http://' + req.headers.host);
}
function fail(res, status) {
  if (!res.headersSent) res.writeHead(status).end();
  else res.destroy();
}
const server = http.createServer((req, res) => {
  req.on('error', () => res.destroy());
  res.on('error', () => req.destroy());
  if (!local(req)) return fail(res, 403);
  const url = req.url.split('?')[0];
  const file = files.get(url);
  if (file) {
    res.writeHead(200, {'Content-Type':file[0], 'Cache-Control':'no-cache'});
    return res.end(file[1]);
  }
  const simulator = url.startsWith('/simulator/');
  if (!simulator && !url.startsWith('/api/') && url !== '/health') return fail(res, 404);
  const target = simulator ? sim : api;
  const headers = {...req.headers, host:host + ':' + target, connection:'close'};
  delete headers.upgrade;
  const upstream = http.request({host, port:target, method:req.method, headers,
    path:simulator ? req.url.slice('/simulator'.length) : req.url, agent:false}, reply => {
    reply.on('error', () => res.destroy());
    if (res.destroyed) return reply.destroy();
    res.writeHead(reply.statusCode, reply.headers);
    reply.pipe(res);
  });
  upstream.on('error', () => fail(res, 502));
  upstream.setTimeout(30000, () => upstream.destroy());
  res.on('close', () => upstream.destroy());
  req.pipe(upstream);
});
server.on('clientError', (_, socket) => socket.destroy());
server.on('upgrade', (req, client, head) => {
  let peer, outgoing;
  function close(error) {
    if (error) console.warn(new Date().toISOString(), 'ws closed', error.code);
    client.destroy();
    peer?.destroy();
    outgoing?.destroy();
  }
  client.on('error', close);
  client.once('close', () => close());
  if (!local(req) || req.method !== 'GET' || req.url.split('?')[0] !== '/api/ws/telemetry' ||
      req.headers.upgrade?.toLowerCase() !== 'websocket') return close();
  outgoing = http.request({host, port:api, path:req.url, agent:false,
    headers:{...req.headers, host:host + ':' + api, connection:'Upgrade'}});
  outgoing.on('error', close);
  outgoing.on('response', response => { response.destroy(); close(); });
  const timer = setTimeout(close, 10000);
  client.once('close', () => clearTimeout(timer));
  outgoing.on('upgrade', (reply, socket, extra) => {
    clearTimeout(timer);
    peer = socket;
    peer.on('error', close);
    peer.once('close', () => close());
    if (client.destroyed) return close();
    const lines = ['HTTP/1.1 101 Switching Protocols'];
    for (const [k,v] of Object.entries(reply.headers)) lines.push(k + ': ' + v);
    client.write(lines.join('\r\n') + '\r\n\r\n');
    if (extra.length) client.write(extra);
    if (head.length) peer.write(head);
    client.pipe(peer).pipe(client);
  });
  outgoing.end();
});
server.listen(port, host, () => console.log(new Date().toISOString(), 'listening', port));
