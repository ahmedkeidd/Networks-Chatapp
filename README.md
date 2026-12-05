# Kalemny Shokran: Real-Time Client-Server Messaging System (CSEN 503)

**Team:** Ahmed Eid, Marly Maged, Ahmed Ehab, Rany Rafik

A real-time chat app for phones and laptops on the same Wi-Fi. A laptop runs the server. Each phone opens a web page, and chats one-to-one or in groups.

- **Server:** Node.js, Express (serves the page) and `ws` (WebSocket server), with SQLite (`node:sqlite`) for storage.
- **Client:** a plain HTML/CSS/JS web app. No build step and nothing to install on the phone.
- **Two application-layer protocols** run on the same server at the same time: **JSON** (Protocol A) and a **pipe-delimited text protocol** (Protocol B). A JSON phone and a text phone can chat with each other.
- **Additional features (the two we chose):** 1) Registration and persistent storage, 2) Group chat.
- **Live server metrics** at `/metrics.html`: active connections, online users, messages/s, bytes/s, average latency.

---

## 1. How to run

### Requirements
- **Node.js 22.13 or newer.** `node:sqlite` is built in from 22.13 with no flag. Check with `node --version`.
- The laptop and all phones on the **same Wi-Fi or hotspot**. Some hotspots block devices from reaching each other (client isolation), so test with your own hotspot before the demo.

### Start the server (laptop)
```bash
npm install
npm start            # same as: node server/index.js
```
The server prints the addresses to use:
```
Server on port 3000
  Chat (this laptop):   http://localhost:3000
  Chat (phones):        http://192.168.1.15:3000
  Live metrics:         http://localhost:3000/metrics.html
  Text protocol:        add ?proto=text to the chat URL
```
If phones cannot connect, allow Node.js through the Windows firewall on **private** networks (Windows Security → Firewall → Allow an app through firewall). To use another port, run `PORT=4000 npm start`.

### Connect the phones
1. On each phone, open `http://<laptop-ip>:3000` in Chrome or Safari. Nothing is edited on the phone.
2. Pick the protocol on the login screen (**JSON** or **Text**). This reloads the page with `?proto=json` or `?proto=text`. The protocol in use is shown next to your name.
3. Type a username and password and tap **Register**. Later, use **Log in**.
4. Tap **＋** to start a chat with a username, create a group, or join a group.
5. To type several lines: on a phone, **Enter** adds a new line and the **Send** button sends. On a computer, **Enter** sends and **Shift+Enter** adds a new line.

### Live metrics (laptop)
Open `http://localhost:3000/metrics.html`. It updates every second with no reload. A value flashes yellow when it changes. The raw JSON is at `/metrics`.

### Tests (server must be running)
```bash
npm test             # db unit tests + WebSocket integration tests (both protocols)
npm run test:load    # load test: 2 / 5 / 20 clients x JSON / text -> tests/loadTestResults.json
```
`tests/wsTest.js` also sends the special-character message (Arabic, quotes, braces, `|`, `\`, typed `\n` and `\t`, real new lines) across both protocols, and a burst of 20 numbered messages. It checks that nothing is lost, duplicated, reordered or changed.

### Before the demo
- Delete old data for a clean start: `server/chat.db`, `server/chat.db-wal` and `server/chat.db-shm`.
- Set every phone's auto-lock to 10 minutes. A locked phone can drop its connection.
- Do one full run with the same laptop, phones and hotspot.

---

## 2. Repository layout

```text
client/                 Web app (served by Express)
  index.html            Screens: login, chat list, chat view, new chat/group popup
  style.css             Mobile-first layout (one pane on phones, two on laptops)
  protocols.js          Client codecs: JSON and text (encode / decode)
  app.js                State, connection + reconnect, outbox/ACK, sync, rendering
  metrics.html          Live metrics dashboard (polls /metrics every second)
server/
  index.js              Entry point: static files, GET /metrics, starts the WebSocket server
  wsServer.js           Connections, heartbeat, login, routing, dedup, delivery to every device
  protocols.js          Server codecs: JSON and text
  db.js                 SQLite schema, password hashing, messages, rooms
  metrics.js            Counters and per-second rates
tests/
  dbTest.js             Unit tests for db.js
  wsTest.js             Integration tests over both protocols
  loadTest.js           Performance measurement (Section 6)
  loadTestResults.json  Results of the last load test
docs/
  report.pdf            Project report (3 pages)
```

---

## 3. Architecture

### Design by layer
- **Network / link layer:** the laptop and the phones join the same Wi-Fi or hotspot, so they share one IPv4 subnet. The server listens on `0.0.0.0:3000` (every interface) and prints its LAN addresses, so phones reach it by typing `http://<laptop-ip>:3000`. There is no discovery service and nothing is configured on the phone. Requirements: the hotspot must not use client isolation, and the laptop firewall must allow port 3000 on private networks.
- **Transport layer:** one long-lived **TCP** connection per device, upgraded to a WebSocket (full duplex, so the server can push messages with no polling). TCP gives in-order, reliable bytes, and WebSocket framing keeps message boundaries. On top of that, the app adds what TCP cannot do across a disconnect: heartbeats on both sides, reconnect, and outbox + ACK + `sync`.
- **Application layer:** two protocols (JSON and text, Section 4) carry the same packets. HTTP is used only to load the page and for `/metrics`.

### Main mechanisms
- **Transport:** every client keeps one WebSocket (over TCP) to `ws://<laptop>:3000/?proto=json|text`. WebSocket keeps message boundaries, so one frame is always exactly one packet and two packets are never merged or split.
- **Server is protocol-agnostic:** `server/protocols.js` decodes each frame into one internal packet `{ type, ...fields }`, and encodes replies in **the receiver's** protocol. `wsServer.js` only sees packets.
- **Many devices per user:** `clients` is a `Map<username, Set<connection>>`. A message goes to every open device of the receiver and to the sender's other devices.
- **Exactly-once delivery** (no loss, no duplicates):
  - The client gives each message an id (`user-time-random`). It shows the message at once as pending (`…`) and keeps it in an **outbox** (saved in `localStorage`).
  - The server saves the message in SQLite, then sends `ack {id, seq}`. Only an ACK removes a message from the outbox (`✓`). After any reconnect the outbox is sent again.
  - A resent message has the same id. SQLite's `UNIQUE(sender, id)` rejects the copy, the server ACKs it again with the original `seq` and **does not deliver it again**.
  - The client also keeps messages in a map keyed by `sender:id`, so it can never show a message twice.
- **Offline sync:** every saved message gets a growing number `seq`. The client remembers the highest `seq` it has seen (`lastSeq`). After each login it sends `sync {lastSeq}` and gets every missed message (direct and group) in order.
- **Order on screen:** messages are sorted by the server's `seq`, not by time, because the phone's and laptop's clocks can differ. Messages that are not yet ACKed go last.
- **Fast reconnect after airplane mode** (`client/app.js`):
  - The browser's `online` event (network is back) and `visibilitychange` event (phone unlocked) reconnect right away.
  - A browser can keep a dead socket "open" for minutes, so the client also sends an app-level `ping` every 3 s. If nothing comes back within 3 s, it drops the socket and reconnects.
  - Retries wait 0.5 s, 1 s, 2 s, then 3 s at most. A connection attempt that hangs for 5 s is abandoned.
  - After it reconnects, the client logs in again with the saved credentials, syncs, and resends its outbox, with no user action.
- **Dead phones on the server:** the server sends a WebSocket ping every 3 s and drops a socket that did not answer the previous one. A phone that vanished leaves the active-connection count within 3–6 s. A closed tab leaves at once. One socket closing only removes that socket, and all others keep working.

### User interface ("Kalemny Shokran")
- A clean black-and-white design in the style of ride-hailing apps: bold type, black buttons, grey inputs, popups that slide up from the bottom on phones, and black pop-up notices at the bottom. The login page has a black panel with an animated dashed "route" line beside the form.
- **No images or web fonts**, so it loads instantly even on a hotspot with no internet. Animations are short and stop if the phone's "reduce motion" setting is on.
- **Phones:** one screen at a time (chat list, then the conversation). **Laptops:** both panes side by side.
- **Chat list:**
  - a separate chat log per user and per group (round black avatars for people, grey squares for groups)
  - last-message preview and time
  - unread badge and the unread total in the tab title
  - a search box
- **Conversation:**
  - day separators and a pop-in animation for new messages only
  - sender names above each message in groups
  - status ticks: `…` sending, `✓` saved on the server, `⚠` failed
  - multi-line messages that are shown exactly as typed (`white-space: pre-wrap`, `textContent`, so no HTML injection)
  - Arabic shown right-to-left automatically (`dir="auto"`)
- **Connection feedback:** a green or red dot, and a black **"Offline · reconnecting…"** banner while the connection is down. Messages typed meanwhile stay queued and send by themselves.
- **Protocol picker** on the login screen, and a JSON / TEXT tag next to your name.

---

## 4. Application-layer protocols

Both protocols carry the same packets and follow the same rules. Only the encoding differs.

### Rules (both protocols)
1. Every packet except `register`, `login` and `ping` needs a logged-in connection. Otherwise the reply is `error "login first"`.
2. Usernames: `A–Z a–z 0–9 _ . -`, 1–32 characters. Group names: the same plus space. Message ids: the same as usernames, up to 64 characters. These characters exclude `|`, `,` and `:`, so they can never break the text protocol.
3. Message text: 1–4000 characters, any Unicode. It is stored and delivered byte-for-byte. Frames are limited to 64 KB.
4. A message id must be unique **per sender**. Sending the same `(sender, id)` again is allowed (that is a retry). It is ACKed again but never delivered twice.
5. The server answers each connection's requests in the order it received them. An ACK means the message is saved on disk.
6. A group message is accepted only from a member of that group. A direct message is accepted only if the receiver exists.
7. `seq` is a server-wide number that only grows. It is the order of messages and the sync cursor.

### Protocol A: JSON (`?proto=json`, default)
One JSON object per WebSocket frame. Field order does not matter. Special characters are escaped by `JSON.stringify`.

| Direction | Type | Example | Fields |
|---|---|---|---|
| C→S | `register` | `{"type":"register","username":"ali","password":"pw"}` | new account name, password |
| C→S | `login` | `{"type":"login","username":"ali","password":"pw"}` | |
| C→S | `message` (direct) | `{"type":"message","id":"ali-k3-x1","to":"mona","text":"hi"}` | `id` client id, `to` receiver |
| C→S | `message` (group) | `{"type":"message","id":"ali-k4-x2","room":3,"text":"hi all"}` | `room` group id |
| C→S | `sync` | `{"type":"sync","lastSeq":42}` | highest `seq` the client has |
| C→S | `create_room` / `join_room` / `list_rooms` | `{"type":"create_room","name":"team"}` · `{"type":"join_room","room":3}` · `{"type":"list_rooms"}` | |
| C→S | `ping` | `{"type":"ping"}` | liveness check |
| S→C | `register_ok` / `login_ok` | `{"type":"login_ok","rooms":[{"id":3,"name":"team"}]}` | groups the user is in |
| S→C | `ack` | `{"type":"ack","id":"ali-k3-x1","seq":57}` | id that was saved, its `seq` |
| S→C | `message` | `{"type":"message","id":"…","from":"ali","to":"mona","room":null,"text":"hi","ts":1733390000000,"seq":57}` | `from` sender, `ts` server time (ms), `seq` order |
| S→C | `history` | `{"type":"history","messages":[ …message objects… ]}` | reply to `sync`, oldest first |
| S→C | `room_ok` / `join_ok` / `rooms` | `{"type":"room_ok","id":3}` · `{"type":"rooms","rooms":[…]}` | |
| S→C | `pong` / `error` | `{"type":"error","text":"unknown recipient"}` | reason |

### Protocol B: Text (`?proto=text`)
One line per frame: `COMMAND|field1|field2|...`. Fields are positional, and an empty field means "none". **Free text (message body, password) is always the last field.** The receiver splits on `|` and joins everything after the fixed fields back together, so `|`, new lines, quotes and backslashes in a message survive with no escaping.

| Direction | Command | Fields |
|---|---|---|
| C→S | `REGISTER\|user\|password` · `LOGIN\|user\|password` | |
| C→S | `DM\|id\|to\|text` | direct message |
| C→S | `ROOM\|id\|roomId\|text` | group message |
| C→S | `SYNC\|lastSeq` | |
| C→S | `CREATE_ROOM\|name` · `JOIN_ROOM\|roomId` · `LIST_ROOMS` · `PING` | |
| S→C | `REGISTER_OK` · `LOGIN_OK\|id:name,id:name` | groups the user is in |
| S→C | `ACK\|id\|seq` | |
| S→C | `MSG\|id\|from\|to\|room\|seq\|ts\|text` | `to` empty for a group message, `room` empty for a direct one |
| S→C | `HISTORY_END\|count` | sent after the `MSG` lines that answer a `SYNC` |
| S→C | `ROOM_OK\|id` · `JOIN_OK` · `ROOMS\|id:name,...` · `PONG` · `ERR\|reason` | |

### How the two differ

| | JSON (A) | Text (B) |
|---|---|---|
| Format | Self-describing (field names in every packet) | Positional (meaning comes from the position) |
| Size per chat message | 94.6 B up, 198.4 B down | 57.6 B up, 123.4 B down (**~39–40% smaller**) |
| Special characters | Escaped by JSON (`\"`, `\n`, `\\`) | Not escaped. Free text is last, and names cannot contain `|` |
| A list (sync reply) | One frame: `history` with an array | Many `MSG` frames + a `HISTORY_END` marker |
| Adding a field | Easy, and old clients ignore it | Changes positions, so both sides must change together |
| Parsing | `JSON.parse` (built in, strict) | `split('|')` per command (hand-written) |
| Debugging | Easy to read, works with any JSON tool | Short, but you must know the field order |

Latency is the same for both (Section 6). The real trade-off is **bandwidth against extensibility and safety**.

---

## 5. Additional features

### Feature 1: Registration and persistent storage
- **What it does:** users register and log in with a password. Every message, user and group is stored on disk, so a user who logs in on a new device gets the full history, and a server restart loses nothing.
- **How it works:**
  - Passwords are hashed with **scrypt** and a random 8-byte salt per user (`salt:hash` in `users.password_hash`). They are checked with `crypto.timingSafeEqual`. The plain password is never stored.
  - **Main design decision: the server ACKs a message only after the SQLite `INSERT` has committed** (WAL mode). An accepted message is therefore always on disk. If the server crashes before the ACK, the client still has the message in its outbox and resends it.
  - Each message row holds a global `seq` (`INTEGER PRIMARY KEY AUTOINCREMENT`). A new device sends `sync` with `lastSeq = 0` and gets every direct and group message it is part of, in order.
- **Known limits:**
  - Passwords travel over plain `ws://` (there is no TLS), so someone on the same Wi-Fi could sniff them.
  - For auto-login after a refresh, the browser keeps the username and password in `localStorage`.
  - No password change or reset, and no limit on login attempts.
  - A single SQLite file on one server, so there is no replication. The history sent to a new device is not paged.

### Feature 2: Group chat
- **What it does:** a user creates a named group, others join it from the list, and a message sent to the group reaches every member on all their devices. Group messages never appear in one-to-one chats.
- **How it works:**
  - Tables `rooms(id, name)` and `room_members(room_id, username)`. Creating a group and adding its creator happen in one transaction.
  - **Main design decision: one stored copy per group message, not one copy per member.** The row has `room_id` and no receiver. On send, the server reads the member list and pushes the message to each online member's sockets. On `sync`, a member gets the message because the query matches `room_id IN (my groups)`. An offline member therefore gets every missed group message exactly once, with no per-member inbox to keep in step.
  - Only members can send to a group (`not in room` otherwise). The client files a message by `room`, so a message with a `room` goes to the group chat and never to a direct chat.
- **Known limits:**
  - Any logged-in user can see and join any group (no invites or approval).
  - There is no leave and no kick. Group names are unique across the whole server.
  - A new member sees the group's earlier history (by design).
  - The member list is read from the database on every group message. That is fine for class-size groups but not tuned for very large ones.

---

## 6. Performance evaluation

All numbers come from `tests/loadTest.js` (`npm run test:load`) and are saved in `tests/loadTestResults.json`.

**Setup (method)**
- **Clients:** N simulated clients (N = 2, 5, 20) connect over WebSocket, once with JSON and once with text.
- **Load:** every client sends **50 direct messages**, one every 50 ms, to the next client in a ring. That is about 17–20 msg/s per client, all sending at the same time.
- **Message size:** the text is `load test message <k>` (19–20 bytes). A full JSON packet is about 95 bytes.
- **Distance:** server and clients run on the same laptop (loopback, `localhost`), so these numbers show the cost of the server and protocol, without Wi-Fi delay. Run `HOST=<laptop-ip> npm run test:load` from another machine to measure over Wi-Fi.
- **Samples:** every scenario is run **3 times** and the table shows the mean. That is 300 / 750 / 3000 messages per row. A warm-up run is not counted.
- **Measured:** **latency** from just before `send()` until the receiver gets the message. **Bytes** come from the server's `/metrics` counters, read before and after each run.

**Results: protocols and number of clients**

| Protocol | Clients | Messages | Avg latency (ms) | p95 (ms) | Throughput (msg/s) | Lost | Dup | Bytes in / msg | Bytes out / msg |
|:--|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| JSON | 2 | 300 | 5.27 | 12.84 | 33.8 | 0 | 0 | 94.6 | 198.4 |
| JSON | 5 | 750 | 4.40 | 8.74 | 85.0 | 0 | 0 | 94.6 | 198.4 |
| JSON | 20 | 3000 | 10.43 | 18.88 | 337.9 | 0 | 0 | 96.3 | 203.7 |
| Text | 2 | 300 | 4.29 | 8.45 | 33.9 | 0 | 0 | 57.6 | 123.4 |
| Text | 5 | 750 | 4.86 | 10.44 | 84.1 | 0 | 0 | 57.6 | 123.4 |
| Text | 20 | 3000 | 10.01 | 18.28 | 336.5 | 0 | 0 | 58.6 | 125.4 |

**Results: additional feature, group chat vs. direct message** (JSON, one sender, 50 messages one every 50 ms, 3 runs)

| Mode | Members | Receivers | Deliveries | Avg latency (ms) | p95 (ms) | Until **all** members have it (ms) | Lost / Dup | Server bytes out / msg |
|:--|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| Direct | 2 | 1 | 150 | 2.58 | 5.07 | 2.58 | 0 / 0 | 191 |
| Group | 2 | 1 | 150 | 3.15 | 4.85 | 3.15 | 0 / 0 | 179 |
| Group | 5 | 4 | 600 | 2.99 | 5.17 | 3.03 | 0 / 0 | 580 |
| Group | 20 | 19 | 2850 | 3.40 | 6.37 | 3.86 | 0 / 0 | 2584 |

**What the results mean**
1. **Latency (scalability):** it stays at about 4–5 ms for 2–5 clients and about doubles to about 10 ms at 20 clients. One Node.js thread serves every socket and writes each message to SQLite, so more clients sending at once means a longer queue. The ~1 ms differences between 2 and 5 clients are within run-to-run noise (timer resolution, garbage collection). Even the worst p95 (19 ms) is far below the 1 s the rubric allows.
2. **Throughput:** it equals the offered load (about 17 msg/s per client: the 50 ms gap plus timer overhead), so 34, 85 and 337 msg/s for 2, 5 and 20 clients. It rises because the load rises. This shows the server was **not saturated** at 20 clients, not that it gets faster with more clients. 0 lost and 0 duplicated in all 8,100 messages.
3. **Protocol comparison (bandwidth):** text is about **39–40% smaller** in both directions (57.6 B against 94.6 B up, 123.4 B against 198.4 B down), because it has no field names, braces or quotes. Latency is the same for both: encoding ~100 bytes takes microseconds, so the time goes to the network stack and the disk. "Out" is about twice "in" because each message makes two packets: the ACK to the sender and the delivery to the receiver.
4. **Group chat vs. direct (additional feature):** latency barely changes with group size. Even with 19 receivers, the last member has the message 3.9 ms after it was sent, against 2.6 ms for a direct message, because the server stores the message **once** and then loops over the members' sockets in memory. The cost that grows is **bandwidth**: about 48 B for the ACK plus ~133 B per receiver, so it grows linearly with the member count. That is the trade-off of server-side fan-out (one upload from the phone, N downloads from the server). The database cost does not grow, because of the one-stored-copy design.
