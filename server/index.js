/* Entry point: serves the web client over HTTP, exposes /metrics, and attaches the WebSocket server.
 * Run with: npm start   (or: node server/index.js)
 */
const http = require('http');
const os = require('os');
const path = require('path');
const express = require('express');
const { startWsServer } = require('./wsServer');
const metrics = require('./metrics');
const db = require('./db');

const PORT = Number(process.env.PORT) || 3000;

const app = express();
app.use(express.static(path.join(__dirname, '..', 'client')));   // index.html, app.js, metrics.html ...
app.get('/metrics', (req, res) => res.json(metrics.getStats()));  // raw numbers (polled by metrics.html)

const server = http.createServer(app);
const ws = startWsServer(server);

// Print the addresses phones can type in, so nobody has to look up the IP by hand.
function lanAddresses() {
  return Object.values(os.networkInterfaces()).flat()
    .filter((a) => a && a.family === 'IPv4' && !a.internal)
    .map((a) => a.address);
}

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Server on port ${PORT}`);
  console.log(`  Chat (this laptop):   http://localhost:${PORT}`);
  for (const ip of lanAddresses()) console.log(`  Chat (phones):        http://${ip}:${PORT}`);
  console.log(`  Live metrics:         http://localhost:${PORT}/metrics.html`);
  console.log(`  Text protocol:        add ?proto=text to the chat URL`);
});

// Graceful shutdown on Ctrl+C
function shutdown() {
  ws.close();
  server.closeAllConnections();
  server.close(() => { db.close(); process.exit(0); });
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
