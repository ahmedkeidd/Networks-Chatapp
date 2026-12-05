const WebSocket = require('ws');

const suffix = Math.random().toString(36).slice(2, 7);
const alice = 'alice' + suffix;
const bob = 'bob' + suffix;
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

function connect(query) {
  return new Promise((resolve) => {
    const socket = new WebSocket('ws://localhost:3000/' + query);
    const inbox = [];
    socket.on('message', (d) => inbox.push(d.toString()));
    socket.on('open', () => resolve({ socket, inbox }));
  });
}

function check(name, condition) {
  console.log((condition ? 'PASS' : 'FAIL') + '  ' + name);
}

(async () => {
  const a = await connect('');
  const b = await connect('?proto=text');

  a.socket.send(JSON.stringify({ type: 'register', username: alice, password: 'pw' }));
  b.socket.send(`REGISTER|${bob}|pw`);
  await wait(300);
  a.socket.send(JSON.stringify({ type: 'login', username: alice, password: 'pw' }));
  b.socket.send(`LOGIN|${bob}|pw`);
  await wait(300);
  check('json login', a.inbox.some((m) => m.includes('login_ok')));
  check('text login', b.inbox.some((m) => m.startsWith('LOGIN_OK')));

  const msg = { type: 'message', id: 'm' + suffix, to: bob, text: 'hello bob' };
  a.socket.send(JSON.stringify(msg));
  a.socket.send(JSON.stringify(msg));
  await wait(300);
  check('text client received json message', b.inbox.some((m) => m.endsWith('|hello bob')));
  check('duplicate was acked again', a.inbox.filter((m) => m.includes('"ack"')).length === 2);
  check('duplicate was not delivered twice', b.inbox.filter((m) => m.endsWith('|hello bob')).length === 1);

  b.socket.send(`DM|r${suffix}|${alice}|hi | alice`);
  await wait(300);
  check('json client received text message', a.inbox.some((m) => m.includes('hi | alice')));

  // offline + sync
  b.socket.close();
  await wait(300);
  a.socket.send(JSON.stringify({ type: 'message', id: 'o' + suffix, to: bob, text: 'while offline' }));
  await wait(300);
  const b2 = await connect('?proto=text');
  b2.socket.send(`LOGIN|${bob}|pw`);
  await wait(300);
  b2.socket.send('SYNC|0');
  await wait(300);
  check('offline message arrives on sync', b2.inbox.some((m) => m.endsWith('|while offline')));
  check('sync ends with marker', b2.inbox.some((m) => m.startsWith('HISTORY_END')));

  // multi-device: second JSON socket for alice
  const a2 = await connect('');
  a2.socket.send(JSON.stringify({ type: 'login', username: alice, password: 'pw' }));
  await wait(300);
  b2.socket.send(`DM|x${suffix}|${alice}|to both devices`);
  await wait(300);
  check('both devices of alice got it',
    a.inbox.some((m) => m.includes('to both devices')) &&
    a2.inbox.some((m) => m.includes('to both devices')));

  // rooms
  a.socket.send(JSON.stringify({ type: 'create_room', name: 'room' + suffix }));
  await wait(300);
  const roomId = JSON.parse(a.inbox.find((m) => m.includes('room_ok'))).id;
  b2.socket.send(`JOIN_ROOM|${roomId}`);
  await wait(300);
  a.socket.send(JSON.stringify({ type: 'message', id: 'rm' + suffix, room: roomId, text: 'room hello' }));
  await wait(300);
  check('room message reaches member', b2.inbox.some((m) => m.endsWith('|room hello')));

  // same id from a different sender must not be dropped
  b2.socket.send(`DM|m${suffix}|${alice}|same id other sender`);
  await wait(300);
  check('same id, different sender delivered', a.inbox.some((m) => m.includes('same id other sender')));

  // unknown recipient
  a.socket.send(JSON.stringify({ type: 'message', id: 'z' + suffix, to: 'nobody' + suffix, text: 'x' }));
  await wait(200);
  check('unknown recipient rejected', a.inbox.some((m) => m.includes('unknown recipient')));

  // list rooms (NEW)
  b2.socket.send('LIST_ROOMS');
  await wait(200);
  check('list rooms works', b2.inbox.some((m) => m.startsWith('ROOMS|') && m.includes('room' + suffix)));

  // bad packet
  a.socket.send('not json');
  await wait(200);
  check('bad packet does not crash server', a.inbox.some((m) => m.includes('bad request')));

  // encapsulation: the TA's nasty test message must arrive byte-for-byte, across both protocols
  // (\\n and \\t below are the two typed characters "\" + "n", not a newline; \n and \t are real ones)
  const nasty = 'مرحبا "quoted" \'single\' {braces} [x] a|b|c back\\slash literal \\n and \\t\nsecond line\n\tthird: done';
  a.socket.send(JSON.stringify({ type: 'message', id: 'n1' + suffix, to: bob, text: nasty }));
  b2.socket.send(`DM|n2${suffix}|${alice}|${nasty}`);
  await wait(300);
  const textMsg = b2.inbox.find((m) => m.startsWith(`MSG|n1${suffix}|`));
  const jsonMsg = a.inbox.map((m) => { try { return JSON.parse(m); } catch { return {}; } }).find((m) => m.id === 'n2' + suffix);
  check('special characters json -> text unchanged', textMsg && textMsg.split('|').slice(7).join('|') === nasty);
  check('special characters text -> json unchanged', jsonMsg && jsonMsg.text === nasty);

  // burst: 20 numbered messages back to back, each must arrive once, in order, none merged
  for (let i = 1; i <= 20; i++) a.socket.send(JSON.stringify({ type: 'message', id: `b${i}_${suffix}`, to: bob, text: String(i) }));
  await wait(500);
  const burst = b2.inbox.filter((m) => m.startsWith('MSG|b')).map((m) => m.split('|').slice(7).join('|'));
  check('burst of 20: no loss, no duplicates, in order', burst.join(',') === Array.from({ length: 20 }, (_, i) => i + 1).join(','));

  // app-level ping (used by the web client to detect a dead connection)
  a.socket.send(JSON.stringify({ type: 'ping' }));
  b2.socket.send('PING');
  await wait(200);
  check('json ping -> pong', a.inbox.some((m) => m.includes('"pong"')));
  check('text PING -> PONG', b2.inbox.includes('PONG'));

  const stats = await (await fetch('http://localhost:3000/metrics')).json();
  console.log('metrics:', stats);
  process.exit(0);
})();