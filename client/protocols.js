/* Client-side codecs: the browser half of server/protocols.js.
 * app.js only works with packet objects ({ type, ...fields }); a codec turns them into wire text and back.
 *   encode(packet) -> one string (one WebSocket frame)
 *   decode(frame)  -> array of packets (text protocol: a sync reply is many frames, so frames are buffered)
 *   reset()        -> forget buffered state (called on every new socket)
 * Choose with ?proto=json (default) or ?proto=text in the page URL.
 */
'use strict';

const CODECS = {
  // ---- Protocol A: JSON. Every frame is one JSON object, same shape as the packet. ----
  json: {
    encode: (p) => JSON.stringify(p),
    decode: (raw) => [JSON.parse(raw)],
    reset() {}
  },

  // ---- Protocol B: pipe-delimited text. "COMMAND|field|field|...", free text is always the last field. ----
  text: {
    history: [],         // MSG lines received while a sync is in progress
    syncsPending: 0,     // SYNC requests sent and not yet closed by HISTORY_END

    reset() { this.history = []; this.syncsPending = 0; },

    encode(p) {
      switch (p.type) {
        case 'register': return `REGISTER|${p.username}|${p.password}`;
        case 'login': return `LOGIN|${p.username}|${p.password}`;
        case 'sync': this.syncsPending++; return `SYNC|${p.lastSeq}`;
        case 'create_room': return `CREATE_ROOM|${p.name}`;
        case 'join_room': return `JOIN_ROOM|${p.room}`;
        case 'list_rooms': return 'LIST_ROOMS';
        case 'ping': return 'PING';
        case 'message':
          return p.room != null ? `ROOM|${p.id}|${p.room}|${p.text}` : `DM|${p.id}|${p.to}|${p.text}`;
        default: throw new Error('text codec: cannot encode ' + p.type);
      }
    },

    decode(raw) {
      const f = raw.split('|');
      const rest = (i) => f.slice(i).join('|');               // last field: may itself contain '|'
      const rooms = (s) => (s ? s.split(',').map((x) => {      // "1:team,2:friends" -> [{id, name}]
        const i = x.indexOf(':');
        return { id: Number(x.slice(0, i)), name: x.slice(i + 1) };
      }) : []);

      switch (f[0]) {
        case 'REGISTER_OK': return [{ type: 'register_ok' }];
        case 'LOGIN_OK': return [{ type: 'login_ok', rooms: rooms(f[1]) }];
        case 'ROOM_OK': return [{ type: 'room_ok', id: Number(f[1]) }];
        case 'JOIN_OK': return [{ type: 'join_ok' }];
        case 'ROOMS': return [{ type: 'rooms', rooms: rooms(f[1]) }];
        case 'ACK': return [{ type: 'ack', id: f[1], seq: f[2] === '' ? null : Number(f[2]) }];
        case 'PONG': return [{ type: 'pong' }];
        case 'ERR': return [{ type: 'error', text: rest(1) }];
        case 'MSG': {
          // MSG|id|from|to|room|seq|ts|text
          const m = { type: 'message', id: f[1], from: f[2], to: f[3] || null,
                      room: f[4] === '' ? null : Number(f[4]), seq: Number(f[5]), ts: Number(f[6]), text: rest(7) };
          if (this.syncsPending > 0) { this.history.push(m); return []; }   // part of a sync reply
          return [m];
        }
        case 'HISTORY_END': {
          const messages = this.history;
          this.history = [];
          this.syncsPending = Math.max(0, this.syncsPending - 1);
          return [{ type: 'history', messages }];
        }
        default: throw new Error('text codec: unknown frame ' + f[0]);
      }
    }
  }
};
