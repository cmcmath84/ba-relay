// Standalone WebSocket audio relay for cross-network streaming.
// Deploy to Render.com, Railway, Glitch, etc.
// Usage: keeper connects as ?role=keeper, monitor connects as ?role=monitor.

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('ba-relay ok');
});

const wss = new WebSocketServer({ server });

let keeper = null;
const monitors = new Set();

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://localhost');
  const role = url.searchParams.get('role');

  if (role === 'keeper') {
    if (keeper && keeper.readyState === 1) keeper.close();
    keeper = ws;
    console.log('Keeper connected');
    for (const m of monitors) {
      if (m.readyState === 1) m.send(JSON.stringify({ type: 'keeper-online' }));
    }
    ws.on('message', (data) => {
      for (const m of monitors) {
        if (m.readyState === 1) m.send(data);
      }
    });
    ws.on('close', () => {
      if (keeper === ws) keeper = null;
      console.log('Keeper disconnected');
    });
  } else {
    monitors.add(ws);
    console.log('Monitor connected (' + monitors.size + ' total)');
    if (keeper && keeper.readyState === 1) {
      ws.send(JSON.stringify({ type: 'keeper-online' }));
    }
    ws.on('close', () => {
      monitors.delete(ws);
      console.log('Monitor disconnected (' + monitors.size + ' remaining)');
    });
  }
});

server.listen(PORT, () => {
  console.log('Relay listening on port ' + PORT);
});
