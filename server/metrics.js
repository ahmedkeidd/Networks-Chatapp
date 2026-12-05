/* Server metrics. wsServer.js calls the counters below; GET /metrics returns getStats() as JSON,
 * and client/metrics.html polls it every second to show a live dashboard.
 */
const PROTOS = ['json', 'text'];
const startTime = Date.now();
const RTT_WINDOW_MS = 10000;      // "recent" latency = average of pings answered in the last 10 s

const total = { connections: 0, messages: 0, delivered: 0, errors: 0, bytesIn: 0, bytesOut: 0 };
let active = 0;
let online = 0;
const byProtocol = Object.fromEntries(
  PROTOS.map((p) => [p, { active: 0, connections: 0, messages: 0, bytesIn: 0, bytesOut: 0 }])
);
let last = { messages: 0, bytesIn: 0, bytesOut: 0 };
let rate = { messagesPerSecond: 0, bytesInPerSecond: 0, bytesOutPerSecond: 0 };
let rttSum = 0, rttCount = 0;     // all-time average
let recentRtt = [];               // [{ at, ms }] for the rolling window

// Once per second, turn running totals into per-second rates
setInterval(() => {
  rate = {
    messagesPerSecond: total.messages - last.messages,
    bytesInPerSecond: total.bytesIn - last.bytesIn,
    bytesOutPerSecond: total.bytesOut - last.bytesOut
  };
  last = { messages: total.messages, bytesIn: total.bytesIn, bytesOut: total.bytesOut };
}, 1000).unref();

const round2 = (n) => Number(n.toFixed(2));

module.exports = {
  connectionOpened(p) { active++; total.connections++; byProtocol[p].active++; byProtocol[p].connections++; },
  connectionClosed(p) { active--; byProtocol[p].active--; },
  setOnlineUsers(n) { online = n; },
  messageSent(p) { total.messages++; byProtocol[p].messages++; },
  messageDelivered() { total.delivered++; },
  error() { total.errors++; },
  bytesReceived(p, n) { total.bytesIn += n; byProtocol[p].bytesIn += n; },
  bytesSent(p, n) { total.bytesOut += n; byProtocol[p].bytesOut += n; },
  pingRtt(ms) {
    rttSum += ms; rttCount++;
    recentRtt.push({ at: Date.now(), ms });
  },
  getStats() {
    const cutoff = Date.now() - RTT_WINDOW_MS;
    recentRtt = recentRtt.filter((r) => r.at >= cutoff);
    const recent = recentRtt.length ? recentRtt.reduce((s, r) => s + r.ms, 0) / recentRtt.length : null;
    return {
      activeConnections: active,
      onlineUsers: online,
      ...total,
      ...rate,
      byProtocol,
      avgPingRttMs: recent === null ? null : round2(recent),          // last 10 s
      avgPingRttAllTimeMs: rttCount ? round2(rttSum / rttCount) : null,
      uptimeSeconds: Math.floor((Date.now() - startTime) / 1000)
    };
  }
};
