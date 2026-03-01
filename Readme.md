
# p2pchat_rust

A **hybrid ring-topology peer-to-peer chat application** in async Rust.  
Ported and improved from a Java/Swing original.

---

## Architecture

```
┌─────────────────────────────────────────┐
│           Coordinator  (port 8080)       │
│  - Manages ring membership              │
│  - Broadcasts announcements + RingUpdate│
│  - Handles peer Leave requests          │
└──────────────┬──────────────────────────┘
               │ registers / unregisters
   ┌───────────▼───────────────────────────┐
   │   Ring (linked list of PeerInfo)      │
   │                                       │
   │  Peer 1 (8100) → Peer 2 (8110) →     │
   │  Peer 3 (8120) → ... → Peer 1        │
   └───────────────────────────────────────┘

Each Peer:
  - Has its own TcpListener on its assigned port
  - Forwards ring messages to its target (next peer)
  - Displays messages addressed to it
  - Runs as an independent OS process with its own egui window
```

### Message types  (`src/types.rs`)

| Kind | Direction | Description |
|---|---|---|
| `Public` | peer → ring | Broadcast; relayed until it completes the circuit |
| `Whisper` | peer → ring | Relayed until `recipient_id` matches; then stops |
| `Leave` | peer → coordinator | Graceful exit |
| `RingUpdate` | coordinator → all peers | Refreshed list of peer IDs |
| `Announcement` | coordinator → all peers | Human-readable event text |

All messages are newline-delimited JSON over plain TCP.

### Whisper design

A whisper carries an explicit `recipient_id`.  Every peer that receives it checks:

- `origin_peer_id == my_id` → completed full circuit, recipient has left → show error
- `recipient_id == my_id` → display it, stop relaying
- otherwise → silently forward to next peer

No password arithmetic, no silent drops.

---

## Project structure

```
src/
  types.rs            — shared Message / PeerInfo / CoordResponse types
  error.rs            — CoordError + PeerError (thiserror)
  coordinator.rs      — async ring management + TCP server
  coordinator_ui.rs   — egui coordinator window
  coordinator_main.rs — coordinator binary entry point
  peer.rs             — async peer networking + relay logic
  peer_ui.rs          — egui peer chat window
  peer_main.rs        — peer binary entry point
```

---

## Building

```bash
cargo build --release
```

Both binaries will be in `target/release/`:

- `coordinator` — the coordinator process
- `peer` — the peer process (spawned automatically by the coordinator)

For the coordinator to spawn peers automatically, make sure both binaries are on your `PATH` or in the same directory:

```bash
cp target/release/peer /usr/local/bin/peer   # or add target/release to PATH
```

---

## Running

**1. Start the coordinator**

```bash
./target/release/coordinator
```

This opens the Coordinator GUI window.

**2. Register peers**

Click **"Register New Peer"** in the coordinator window.  
This will:
1. Allocate a `PeerInfo` (id, port, ring target)
2. Spawn a `peer` child process with the info as a JSON argument
3. Open a separate Peer chat window

Repeat for as many peers as you like.

**3. Chat**

- Select **"public"** in the dropdown to send to everyone in the ring
- Select a specific **"peer N"** to send a whisper (only that peer sees the content)
- Click **"Leave"** or type **"exit"** in the chat window to exit the ring gracefully

**4. Manual peer spawn** (if auto-spawn fails)

The coordinator's event log will print the exact command:

```bash
./target/release/peer '{"id":2,"port":8110,"target_host":"localhost","target_port":8100}'
```
