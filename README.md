# Chord DHT

A C++ implementation of Chord, the peer-to-peer algorithm behind a lot of
real distributed hash tables. A handful of `node` processes arrange
themselves into a ring and split up ownership of key/value data, so any node
can resolve any key by forwarding the request a few hops around the ring.
No coordinator, no single point of failure. A separate `client` binary
connects to any one node and uploads/searches for data.

## How it works

Every node and every uploaded key gets hashed with SHA-1 down to a small
integer (`gethash()` in `ChordNode/util.cpp`). The ring here is only 4 bits
wide, so IDs run 0–15 — deliberately small so a whole ring fits on screen
during a demo. Real Chord deployments use 160-bit IDs; `m` is just hardcoded
smaller here.

Nodes sit on that ring by ID, and a key belongs to the first node whose ID
is greater than or equal to the key's hash, walking clockwise. Each node
keeps a `successor` and `predecessor` pointer plus a small finger table for
routing (`ChordNode/nodeclass.h`). The first node in a ring runs
`create_ring`; everyone else runs `join <ip> <port>` against any existing
member, which does a `findsuccessor` lookup to figure out where the new
node belongs.

Consistency is maintained by a background thread (`stable()` in
`ChordNode/nodesync.cpp`) that runs on every node every 5 seconds. It asks
its successor who its predecessor is, notices if someone spliced in between,
fixes its own pointers, and re-notifies its successor. When a node's
predecessor changes it migrates over any keys that now belong to the new
neighbor. That loop is basically the whole reason the ring can heal itself
as nodes join and leave.

Uploads and searches use the finger table to skip nodes. Each hop chooses
the furthest finger clockwise up to the key's hash. If no finger improves
on the immediate successor or the shortcut cannot connect, the request
goes to the successor.
The owner copies the key to up to two successors. During stabilization,
each node fetches the primary keys of its two nearest predecessors to fill
gaps and discard replicas outside its range. An incomplete refresh leaves
existing replicas in place. This transfers full key lists each cycle, so
the demo works best with small datasets.

Searches return the first matching primary or replica. On `leave`, a node
transfers its primary keys to its successor and reconnects its neighbors.

All of this rides on raw BSD sockets (`ChordNode/nodeserver.cpp`). Each node
listens on its own IP:port, and every command — `findsuccessor`, `notify`,
`upload`, `search`, `changepred`, etc. — is just a space-separated string
over a plain TCP connection. No serialization library, no HTTP.

Node processes log their own lifecycle (ring creation, joins, leaves,
successor/predecessor changes, connection failures) to stdout with
timestamps and levels, e.g.:

```
[2026-07-21T08:38:24Z] [INFO] [node 13 127.0.0.1:10001] joined ring via 127.0.0.1:10000
```

## Repository layout

```
ChordNode/    node.cpp (entry point), nodeclass.* (ring state), nodeserver.*
              (socket listener + command handling), nodesync.* (stabilization
              thread), storage.* (SQLite), util.* (hashing, socket helpers),
              log.* (logging)
ChordClient/  client.cpp (entry point), clientutil.* (socket helpers)
CMakeLists.txt        build definition
Dockerfile            multi-stage build for a containerized node/client image
docker-compose.yml    4-node ring + client container, see Docker section below
create_nodes.py / create_clients.py   copy the compiled binaries into
                                        NodeN/ClientN folders for a local demo
port_map_finder.cpp   standalone dev utility that computes which ring ID a
                       range of ports would hash to, useful when you want a
                       demo node to land on a specific ID
files/                output of port_map_finder.cpp, not read at runtime
```

## Requirements

CMake 3.16+, a C++11 compiler, OpenSSL, SQLite 3, and pthreads/BSD
sockets — so Linux or macOS. Hasn't been tried on Windows.

On macOS: `brew install openssl@3` (plain Apple Clang is fine, no need for a
separate GCC). On Linux: `sudo apt install libssl-dev libsqlite3-dev build-essential` or
your distro's equivalent.

## Build

```sh
cmake -B build
cmake --build build
```

Produces `ChordNode/node` and `ChordClient/client`. To rebuild clean, delete
`build/` first.

## Run

### Interactively

```sh
./ChordNode/node
Enter Node IP
127.0.0.1
Enter Node Portno
10000
$ create_ring
```

In another terminal, to join it:

```sh
./ChordNode/node
Enter Node IP
127.0.0.1
Enter Node Portno
10001
$ join 127.0.0.1 10000
```

Each node needs a unique ID. If the join lookup finds that another node
already owns the ID, restart the joining node with a different port.
Let the ring stabilize between joins. Simultaneous joins can both see
the same ID as available.

Node commands:

| Command | Effect |
|---|---|
| `create_ring` | Bootstrap a new ring (first node only) |
| `join <ip> <port>` | Join an existing ring via a known member |
| `display` | Print this node's ID, successor, and predecessor |
| `fingertable` | Print this node's finger (routing) table |
| `data_display` | Print the keys stored on this node |
| `leave` | Cleanly leave the ring, migrating data to the successor |

### Non-interactively

`node` also accepts its startup command as arguments instead of prompting,
which is what the Docker setup below uses (a container has no stdin to type
into):

```sh
./ChordNode/node 127.0.0.1 10000 create_ring
./ChordNode/node 127.0.0.1 10001 join 127.0.0.1 10000
```

A node started this way skips the interactive prompt entirely and just
stays alive as a background process — there's no `leave`/`display` etc.
available for it since there's no command loop to type them into. If you
need to poke at it, run `client` against it, or `docker compose exec` into
its container.

### Client

```sh
./ChordClient/client
Enter IP to connect
127.0.0.1
Enter Port no
10000
$ upload operatingsystem
File Uploaded to Server
$ search operatingsystem
127.0.0.1 10001
```

`upload <string>` returns `File Uploaded to Server` once the owner commits
the key to SQLite. Replication happens separately. `UPLOAD_UNCONFIRMED`
means the client could not confirm the write. Retrying the same key is safe.
Use a single word for the key or the server returns `INVALID_UPLOAD`.
`search <string>` returns the `ip port` of a node holding the key, or
`NOT_FOUND` when the owner has no matching key. `exit` quits.

### Local storage and restarts

Each node saves its primary and replica keys in
`.chord-data/<host>-<port>.sqlite3` under its working directory.
SQLite runs inside the node process. Searches still use in-memory maps.

Restart with the same host, port and data directory to recover keys.
Use `join` if the ring is still running. After a full shutdown, start
one node with `create_ring` and have the others rejoin. Nodes rebuild
ownership and routing information as the ring stabilizes.

Set `CHORD_DATA_DIR` to choose another directory. Use a fresh directory
for an unrelated ring that reuses the same addresses. If a database
cannot be opened or read, startup fails instead of silently starting empty.

### Local multi-node demo

`create_nodes.py`/`create_clients.py` copy the compiled binaries into
`Node0/`, `Node1/`, ... and `Client0/`, `Client1/`, ... so you can run
several independent instances without them fighting over one working
directory:

```sh
python3 create_nodes.py 4      # Node0..Node3, each with its own ./node
python3 create_clients.py 2    # Client0..Client1, each with its own ./client
```

`cmake --build build --target script` runs both of these for you after
building. Then `cd NodeX && ./node` per terminal.

## Docker

For a ring without juggling terminals, there's a `Dockerfile` and
`docker-compose.yml` that bring up a 4-node ring plus a client container:

```sh
docker compose up --build
```

`node0` bootstraps the ring; `node1`–`node3` join it against `node0` by
Compose service name (Docker's embedded DNS resolves `node0` to the right
container — that's also why `NodeServer` binds all interfaces rather than a
parsed IP literal, since a hostname isn't something you can `inet_addr()`).
Ring ports are published to the host as `10000`–`10003`.
Inside Compose, connect to `node2` on port `10015` and the other nodes on
port `10000`. This gives the four nodes distinct, evenly spaced ring IDs.

To actually use it:

```sh
docker compose exec client ./client
Enter IP to connect
node0
Enter Port no
10000
$ upload somekey
```

`docker compose logs node0` (or any service) shows that node's structured
log output, useful for watching stabilization converge. `docker compose
down` stops the containers and retains each node’s named data volume.
Adding `--volumes` deletes the stored keys.

## Testing

With Python 3.8+ installed, CMake registers the integration suite with
CTest. No Python packages or Docker containers are required.

```sh
cmake -B build -DBUILD_TESTING=ON
cmake --build build
(cd build && ctest --output-on-failure)
```

The suite starts up to five local nodes on temporary ports and connects
over loopback. The nodes listen on all interfaces, so run the tests on
a trusted network. Allow a few minutes for the ring to stabilize between
membership changes.

The tests cover the interactive client, duplicate joins, key migration,
replica placement, finger routing, concurrent uploads and searches across
all 16 hash IDs, an owner crash, a graceful departure, restart recovery,
and database errors. Tests use temporary data directories.
