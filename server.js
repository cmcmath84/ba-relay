// Standalone WebSocket audio relay for cross-network streaming.
// Supports multiple keepers with automatic failover:
// first keeper = active, others = standby. If active drops, standby promotes.

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('ba-relay ok');
});

const wss = new WebSocketServer({ server });

let activeKeeper = null;
const standbyKeepers = new Set();
const monitors = new Set();

function notifyMonitors(msg) {
  const data = JSON.stringify(msg);
  for (const m of monitors) {
    if (m.readyState === 1) m.send(data);
  }
}

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://localhost');
  const role = url.searchParams.get('role');

  if (role === 'keeper') {
    if (!activeKeeper || activeKeeper.readyState !== 1) {
      activeKeeper = ws;
      console.log('Keeper connected (active)');
    } else {
      standbyKeepers.add(ws);
      console.log('Keeper connected (standby, ' + standbyKeepers.size + ' total)');
    }
    notifyMonitors({ type: 'keeper-online' });

    ws.on('message', (data) => {
      if (ws !== activeKeeper) return;
      for (const m of monitors) {
        if (m.readyState === 1) m.send(data);
      }
    });

    ws.on('close', () => {
      if (ws === activeKeeper) {
        activeKeeper = null;
        for (const s of standbyKeepers) {
          if (s.readyState === 1) {
            activeKeeper = s;
            standbyKeepers.delete(s);
            console.log('Standby keeper promoted to active');
            break;
          }
        }
        if (!activeKeeper) console.log('All keepers disconnected');
      } else {
        standbyKeepers.delete(ws);
      }
    });
  } else {
    monitors.add(ws);
    console.log('Monitor connected (' + monitors.size + ' total)');
    if (activeKeeper && activeKeeper.readyState === 1) {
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
