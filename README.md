# Real-Time Client-Server Messaging System (CSEN 503)

A full-stack, mobile-friendly real-time messaging application built on **Node.js**, **WebSockets (`ws`)**, and **SQLite (`node:sqlite`)**. Designed for local Wi-Fi deployment where a laptop hosts the central server and team members connect via mobile phones or browsers.

---

## 1. Architecture & IP Stack Design Decisions

### Network & Link Layer
* **Local Wi-Fi Discovery:** The HTTP and WebSocket server binds to `0.0.0.0:3000` (`server/index.js`), listening on all network interfaces so any mobile client on the same subnet/Wi-Fi router can reach it via the laptop's LAN IPv4 address.
* **Resilient Reconnection:** If a phone drops Wi-Fi or switches networks, `client/app.js` uses **exponential back-off** (`0.5s → 1s → 2s → ... → 10s max`) to re-establish the connection and automatically re-authenticates from memory.

### Transport Layer
* **Persistent Full-Duplex TCP/WebSocket:** Built over WebSockets (`ws`) for low-overhead, bi-directional message streaming without HTTP polling.
* **Dead-Socket Detection (Heartbeat):** Every 15 seconds (`server/wsServer.js`), the server sends a WebSocket `ping` frame. Sockets that fail to respond with `pong` are terminated (`s.terminate()`), freeing resources and accurately tracking round-trip time (RTT).
* **Fault Isolation:** Each client socket is tracked inside a `Map<username, Set<client>>`. Disconnecting or terminating one socket only removes that specific device from the set without disrupting other active sessions or the user's other logged-in devices.
* **Zero Message Loss & Zero Duplication:**
  * **Client Outbox & ACKs:** Every outgoing message receives a client-generated unique ID (`user-timestamp-random`). It is rendered immediately as *pending* (`…`), saved to `localStorage`, and pushed to an `outbox`. On reconnect, un-ACKed messages are automatically flushed.
  * **Server-Side Deduplication:** SQLite enforces `UNIQUE (sender, id)` on the `messages` table. If a retried message arrives twice, `db.saveMessage()` catches the constraint violation, skips re-broadcasting to recipients, and re-sends the original `ack` + sequence number (`seq`).
  * **Offline Synchronization (`sync`):** Every persisted message receives a monotonically increasing `seq` (`INTEGER PRIMARY KEY AUTOINCREMENT`). Upon login/reconnect, the client sends `{ type: 'sync', lastSeq }`, and the server returns all missed direct and group messages with `seq > lastSeq`.

### Application Layer
* **Dual Application-Layer Protocols:** Supports two interchangeable wire protocols over the same WebSocket server (`?proto=json` or `?proto=text`), allowing clients using different encodings to chat seamlessly in real time.
* **Real-Time Observability:** Exposes a live `GET /metrics` HTTP endpoint (`server/metrics.js`) reporting active connections, online users, per-protocol byte/message counters, throughput (`messagesPerSecond`, `bytesInPerSecond`, `bytesOutPerSecond`), error counts, and average WebSocket ping RTT.

---

## 2. Application-Layer Protocol Implementations

The server selects the codec per connection using the URL query parameter (`ws://<host>:3000/?proto=json` by default, or `?proto=text`) via `server/protocols.js`. Both codecs decode incoming frames into a unified internal packet structure so `wsServer.js` remains protocol-agnostic and translates transparently between JSON and Text clients.

### Protocol A: JSON Protocol (`?proto=json`)
* **Format:** Self-describing UTF-8 JSON objects (`JSON.stringify` / `JSON.parse`).
* **Advantages:** Native browser support, extensible schema, and safe handling of arbitrary characters (including `|`, newlines, and emojis) without escaping.
* **Packet Syntax:**
  * **Auth:** `{"type":"register","username":"alice","password":"pw"}` | `{"type":"login","username":"alice","password":"pw"}`
  * **Direct Message:** `{"type":"message","id":"m1","to":"bob","text":"hello"}`
  * **Group Message:** `{"type":"message","id":"m2","room":1,"text":"hi room"}`
  * **Rooms & Sync:** `{"type":"create_room","name":"team"}` | `{"type":"join_room","room":1}` | `{"type":"list_rooms"}` | `{"type":"sync","lastSeq":42}`
  * **Server Replies:** `{"type":"ack","id":"m1","seq":10}` | `{"type":"message","id":"m1","from":"alice","to":"bob","room":null,"text":"hello","ts":1700000000,"seq":10}` | `{"type":"history","messages":[...]}` | `{"type":"error","text":"..."}`

### Protocol B: Custom Pipe-Delimited Text Protocol (`?proto=text`)
* **Format:** Compact, positional ASCII/UTF-8 strings delimited by `|` (`COMMAND|arg1|arg2|...`).
* **Advantages:** Eliminates JSON structural overhead (`{ }`, `" "`, field names), reducing bandwidth by **~41%** per message.
* **Delimiter Safety:** Usernames (`NAME_OK`), room names (`ROOM_OK`), and message IDs (`ID_OK`) are validated by regex to disallow `|`. Message bodies use `p.slice(3).join('|')` during decoding so `|` characters inside message text are preserved intact.
* **Packet Syntax:**
  * **Client → Server:**
    * `REGISTER|<username>|<password>`
    * `LOGIN|<username>|<password>`
    * `DM|<id>|<to>|<text>`
    * `ROOM|<id>|<roomId>|<text>`
    * `CREATE_ROOM|<name>` / `JOIN_ROOM|<roomId>` / `LIST_ROOMS`
    * `SYNC|<lastSeq>`
  * **Server → Client:**
    * `REGISTER_OK` | `LOGIN_OK|<id1>:<name1>,<id2>:<name2>`
    * `ACK|<id>|<seq>`
    * `MSG|<id>|<from>|<to>|<room>|<seq>|<ts>|<text>`
    * `HISTORY_END|<count>` (sent after streaming missed `MSG|...` lines)
    * `ROOM_OK|<id>` | `JOIN_OK` | `ROOMS|<id1>:<name1>,...` | `ERR|<reason>`

---

## 3. Implemented Additional Functionalities

In addition to all core requirements, we implemented the following **two additional functionalities** from the project specification:

### 1. User Registration & Persistent Database Storage Across Devices
* **Database Schema (`server/db.js`):** Uses Node's built-in synchronous SQLite engine (`node:sqlite`) in WAL mode (`PRAGMA journal_mode = WAL`) with foreign keys enabled (`PRAGMA foreign_keys = ON`).
* **Security:** Passwords are never stored in plaintext. `registerUser()` generates a random 8-byte hex salt and hashes passwords using `crypto.scryptSync(pw, salt, 32)`. `loginUser()` verifies credentials using `crypto.timingSafeEqual()` to prevent timing attacks.
* **Cross-Device & Offline Persistence:**
  * All users, room memberships, and messages are stored permanently in `server/chat.db`.
  * A user can log into the same account simultaneously from a laptop and a phone (`clients` maps each username to a `Set` of active sockets); outgoing messages are delivered to all active devices of both sender and recipient.
  * Logging in from a brand-new device sends `sync` with `lastSeq = 0`, reconstructing the user's complete historical direct and group chat logs.

### 2. Multi-User Group Chat Functionality
* **Room Management (`rooms` & `room_members` tables):**
  * Users can create named groups (`create_room`), list all available groups on the server (`list_rooms`), and join existing groups (`join_room`) via the mobile-friendly `+` modal in the UI (`client/index.html`).
  * Creating a room wraps room creation and creator membership in an atomic SQLite transaction (`BEGIN` / `COMMIT` / `ROLLBACK`).
* **Access Control & Broadcasting:**
  * Before accepting a group message, `wsServer.js` queries `db.getRoomMembers(msg.room)` and rejects non-members with `not in room`.
  * Validated group messages are persisted once with a single `seq` and fanned out to every online member's connected devices (`deliver()`), displaying the sender's username above each bubble in the UI.

---

## 4. Repository Directory Structure

```text
├── client/
│   ├── index.html          # Mobile-first responsive UI (Login, Chat List, Chat View, Room Modal)
│   ├── style.css           # WhatsApp-inspired responsive CSS (safe-area insets, mobile/desktop split)
│   └── app.js              # WebSocket JSON client, localStorage cache, outbox, exponential back-off
├── server/
│   ├── index.js            # Express static server, /metrics HTTP endpoint, graceful shutdown
│   ├── wsServer.js         # WebSocket server, heartbeat ping/pong, routing, dedup & multi-device delivery
│   ├── protocols.js        # Application-layer codecs (JSON and custom pipe-delimited Text)
│   ├── db.js               # SQLite schema, scrypt auth, prepared statements, atomic transactions
│   ├── metrics.js          # Real-time throughput, byte counters, active connection & RTT tracker
│   └── chat.db             # Persistent SQLite database (auto-created on first run)
├── tests/
│   ├── dbTest.js           # Unit tests for auth, deduplication, sync, and group constraints
│   ├── wsTest.js           # Integration tests across JSON & Text clients, offline sync, and multi-device
│   ├── loadTest.js         # Automated benchmark script (2, 5, 20 clients across JSON & Text)
│   └── loadTestResults.json# Recorded benchmark output
└── README.md               # Project documentation & performance evaluation
```

---

## 5. How to Run (Laptop Server & Mobile Phones)

### Prerequisites
* **Node.js v22.5.0 or higher** (required for the built-in `node:sqlite` module).
* The laptop (server) and all mobile phones (clients) must be connected to the **same local Wi-Fi network** (ensure AP/client isolation is disabled on the router or mobile hotspot).

### Step 1: Start the Server on the Laptop
1. Open a terminal in the project root directory and install dependencies:
   ```bash
   npm install express ws
   ```
2. Start the server:
   ```bash
   node server/index.js
   ```
   You should see: `Server on port 3000`.
3. Test locally on the laptop by opening a browser to:
   * **Chat App:** `http://localhost:3000`
   * **Live Server Metrics:** `http://localhost:3000/metrics`

### Step 2: Find the Laptop's Local Wi-Fi IP Address
* **Windows (Command Prompt / PowerShell):**
  ```cmd
  ipconfig
  ```
  Look under **Wireless LAN adapter Wi-Fi** for **IPv4 Address** (e.g., `192.168.1.15`).
* **macOS / Linux (Terminal):**
  ```bash
  ifconfig | grep "inet "
  # or on Linux:
  ip -4 addr show
  ```
  Note the local network IP (typically `192.168.x.x` or `10.x.x.x`).

*(Note: If phones cannot connect, allow Node.js / port `3000` through your laptop's firewall—e.g., Windows Defender Firewall → Allow an app through firewall).*

### Step 3: Connect from Mobile Phones
1. Ensure each phone is connected to the **same Wi-Fi network** as the laptop.
2. Open Chrome (Android) or Safari (iOS) on the phone and navigate to:
   ```text
   http://<LAPTOP_IP>:3000
   ```
   *(Example: `http://192.168.1.15:3000`)*
3. **Register & Chat:**
   * Enter a username (letters, digits, `_`, `.`, `-`) and password, then tap **Register**.
   * Tap **＋** in the top bar to start a direct chat by username, create a new group, or join an existing group.
   * **Offline Sync Demo:** Turn on Airplane Mode on Phone B, send messages from Phone A, then turn Airplane Mode off on Phone B—the client automatically reconnects and syncs all missed messages without refreshing.

### Step 4: Run Automated Tests & Benchmarks
With `node server/index.js` running in one terminal, open a second terminal:
```bash
# 1. Database unit tests
node tests/dbTest.js

# 2. Cross-protocol WebSocket & multi-device integration tests
node tests/wsTest.js

# 3. Load test (2, 5, and 20 concurrent clients for JSON vs. Text)
node tests/loadTest.js
```

---

## 6. Performance Evaluation

**Setup:** `tests/loadTest.js` simulates clients connecting over WebSocket to the server on the same machine. Each client sends 50 direct messages (one every 50 ms) to the next client in a ring. Latency is measured from just before send until the recipient receives the message. Byte counts come from the server's `/metrics` endpoint. A warm-up run is discarded, and the table below shows a representative run.

| Protocol | Clients | Avg Latency (ms) | p95 Latency (ms) | Throughput (msg/s) | Lost | Duplicates | Bytes In / Msg | Bytes Out / Msg |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **JSON** | 2 | 4.01 | 5.78 | 32.81 | 0 | 0 | 94.6 | 198.4 |
| **JSON** | 5 | 4.83 | 8.52 | 81.66 | 0 | 0 | 94.6 | 198.4 |
| **JSON** | 20 | 15.27 | 31.29 | 326.29 | 0 | 0 | 95.6 | 200.4 |
| **Text** | 2 | 3.89 | 5.71 | 32.76 | 0 | 0 | 55.6 | 117.4 |
| **Text** | 5 | 4.83 | 9.09 | 81.97 | 0 | 0 | 55.6 | 117.4 |
| **Text** | 20 | 14.93 | 28.01 | 325.53 | 0 | 0 | 56.6 | 119.4 |

### Key Findings
1. **Latency:** Average end-to-end delivery latency remained ~4–5 ms for small groups (2–5 clients) and ~15 ms under 20 concurrent clients, well below human perception thresholds for real-time chat.
2. **Protocol Comparison (JSON vs. Custom Text):**
   * **Bandwidth Savings:** The pipe-delimited text protocol consumes **~41% fewer bytes** per message in both directions (`55.6 B` vs. `94.6 B` inbound; `117.4 B` vs. `198.4 B` outbound) by omitting JSON keys and quotation marks.
   * **Speed vs. Extensibility Trade-off:** End-to-end latency is virtually identical (`3.89 ms` vs. `4.01 ms`), proving that the primary advantage of the custom text protocol is **network bandwidth efficiency**, whereas JSON offers easier schema extensibility.
3. **Scalability & Reliability:** Scaling from 2 to 20 concurrent clients increased aggregate throughput 10× (from `~33 msg/s` to `~326 msg/s`) with **0 lost messages** and **0 duplicates**, validating SQLite WAL mode and per-sender `(sender, id)` deduplication under concurrent load.