# kvstore

## Introduction

kvstore is a small Dynamo-style key/value store written in Go. It runs as a cluster of independent server processes that split the key space between them, keep several copies of every key, and keep answering while some nodes are down.

I built it to learn the pieces a distributed store is made of, which include a wire protocol over raw TCP, concurrent request handling, consistent hashing, quorum replication, logical clocks and read repair. It uses only the Go standard library.

A single machine holding all the data is simple, but it limits how much you can store and fails all at once. kvstore spreads keys over many nodes and replicates each one, so losing a node costs neither data nor availability as long as a majority of each key's owners are still up.

## Features

- **GET and PUT** for string keys and values.
- **Custom TCP protocol.** Every message is a 4-byte big-endian length followed by a JSON body, capped at 1 MB so a corrupt or hostile length prefix can't make a node allocate gigabytes. The same framing carries client requests and server-to-server replication.
- **Concurrency.** Each connection gets its own goroutine, and a mutex guards the store. A connection can carry any number of requests, and `Close` drops every open connection, which makes it easy to simulate a crash.
- **Consistent hashing with virtual nodes.** Each server is hashed onto the ring at 64 points by default (`-vnodes`). With one point per server, 1,000 keys split anywhere from 4 to 478 per node. With 64 points they land between 187 and 225 per node. Adding a sixth server to five moves about a sixth of the keys.
- **Quorum replication.** Each key has `-replicas` owners (3 by default): the primary and the next distinct nodes clockwise on the ring. The primary stores a PUT, forwards it to the other owners in parallel, and replies OK once a majority of owners, itself included, hold it.
- **Quorum reads.** The client asks every owner and needs a majority to answer. Because writes also need a majority, any read majority overlaps the last successful write.
- **Last-writer-wins with Lamport timestamps.** The primary stamps every write with its Lamport time plus its own address as a tiebreak, so all replicas agree on the winner. Replicas keep the newest version they've seen, so late retries and repairs can't roll a value back.
- **Read repair.** After a GET, the client pushes the newest version in the background to any owner that answered with an older one or nothing. `Close` waits for those pushes, so a short-lived CLI process doesn't exit first.
- **Joining and leaving at runtime.** `kvcli join` and `kvcli leave` change the membership in two phases and move only the keys whose owners changed. Adding a sixth node to five sent 17.7% of all copies, close to the ideal 1/6.
- **Benchmark tool.** `kvbench` runs concurrent clients against a live cluster and reports throughput and latency percentiles.
- **Connection pooling.** Opening a fresh connection per request eventually exhausts the machine's ephemeral ports, because closed connections sit in TIME_WAIT. The pool reuses connections and retries once on a fresh one if a reused connection turns out to be dead, for example because the peer restarted.

## Architecture Overview

Every server starts with a list of node addresses and builds a ring from it. Each process builds the same ring from the same list, so they all agree on who owns what without coordinating. The list can change at runtime (see Changing membership). Clients fetch the list from any node and re-fetch it when a node tells them their view is stale.

### Client (`client`, `cmd/kvcli`)

- Uses the ring to find a key's owners.
- Sends PUT to the primary only.
- Sends GET to every owner at once, waits for a majority, and returns the value with the newest version.
- Starts read repair for stale owners.

### Server (`server`, `cmd/kvserver`)

- Accepts connections and serves each in its own goroutine.
- Keeps an in-memory map from key to value and version.
- For a PUT it is the primary for, it stamps a version, stores it, forwards it to the other owners, and waits for a write quorum.
- For a REPLICATE from a primary or from read repair, it keeps the newer of the stored and incoming versions and reports which one it kept.
- For a GET, it returns its local value and version.
- It answers `ErrWrongNode` to any GET, PUT or REPLICATE for a key it doesn't own (for a PUT, a key it isn't the primary for). The client then refreshes its membership and retries.

### Ring (`ring`)

- Maps each key to the first virtual node clockwise from its hash, then walks on to collect distinct physical nodes for the replicas.
- Is read-only after it's built, so the server shares one ring across all its goroutines. A membership change builds a new ring and swaps it in.

### Protocol (`protocol`) and clock (`clock`)

- `protocol` defines the request and response types, the framing, `Version` with its ordering, and the connection pool.
- `clock` is a Lamport clock with `Tick` for local writes and `Observe` for timestamps seen from other nodes.

## Getting Started

### Prerequisites

- Go 1.22 or newer. There are no other dependencies.

### Building

```sh
git clone https://github.com/kevinw93/kvstore.git
cd kvstore
go build -o bin/ ./cmd/...
```

This produces `bin/kvserver`, `bin/kvcli` and `bin/kvbench`.

### Running a cluster

```sh
./scripts/start.sh
```

The script builds both binaries and starts five servers on `127.0.0.1:7001` through `127.0.0.1:7005`. Ctrl-C stops all of them.

To start a node by hand:

```sh
./bin/kvserver -addr 127.0.0.1:7001 -nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003,127.0.0.1:7004,127.0.0.1:7005
```

`-addr` must appear in `-nodes`. `-replicas` and `-vnodes` must be the same on every server and client.

Servers bind to localhost unless you pass a different `-addr`. There is no authentication, so don't expose them to a network you don't trust.

## Usage

`kvcli` only needs one live node in `-nodes`. It fetches the rest of the membership from the first one. These examples pass the full list in a shell variable anyway.

```sh
NODES=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003,127.0.0.1:7004,127.0.0.1:7005
```

### PUT

```sh
./bin/kvcli -nodes $NODES put greeting "hello world"
```

Prints `OK` once a write quorum has the value, or an error such as `write quorum not reached`.

### GET

```sh
./bin/kvcli -nodes $NODES get greeting
```

Prints the newest value a majority of owners returned, or `(not found)` with exit status 1.

## Testing Fault Tolerance (Manual)

1. Start the cluster with `./scripts/start.sh` and write a key.

   ```sh
   ./bin/kvcli -nodes $NODES put mydata "important value"
   ```

2. Kill one server. Pick one that isn't the key's primary for the write steps below.

   ```sh
   pkill -f 'kvserver -addr 127.0.0.1:7002'
   ```

3. Read the key. With 3 replicas, two answers are a majority, so the read still succeeds.
4. Write it again. If the dead node is one of the key's replicas, the primary plus the remaining replica still make a majority, so the write succeeds. Kill a second owner and both reads and writes fail with a quorum error.
5. Restart the killed node. It comes back empty, because data lives only in memory.

   ```sh
   ./bin/kvserver -addr 127.0.0.1:7002 -nodes $NODES &
   ```

6. Read the key again. The client notices the restarted node has nothing and repairs it in the background. A following read finds the value on all three owners.

A PUT goes only to the key's primary, so if the primary is down, writes to that key fail until it comes back. Reads keep working.

## Changing membership

To add a node, start it with the new full list, then join it:

```sh
./bin/kvserver -addr 127.0.0.1:7006 -nodes $NODES,127.0.0.1:7006 &
./bin/kvcli -nodes $NODES join 127.0.0.1:7006
```

To remove it, leave first, then stop the process:

```sh
./bin/kvcli -nodes $NODES leave 127.0.0.1:7006
```

A change runs in two phases. First every node, old and new, swaps in the new ring. Then every node sends each key it holds to any owner the key gained, and deletes keys it no longer owns once those sends succeed. The transfers wait until every node has the new ring, because a node refuses keys it doesn't think it owns.

`join` and `leave` print how much moved. Each key is counted once, by its old primary. Every old holder sends its own copy, so the network carries up to `-replicas` times the reported copies. Keys still in transit can briefly read as missing.

There's no failure detection. A crashed node stays in the membership until someone runs `leave` for it, and its keys aren't handed off.

## Benchmarking

With the cluster running:

```sh
./bin/kvbench -nodes 127.0.0.1:7001 -clients 32 -keys 10000 -duration 10s -reads 0.5
```

It writes every key once, then runs a random mix of reads and writes for the duration, and prints ops/sec and p50/p95/p99/max latency for each phase.

Results from one laptop, with all five servers and the benchmark on the same machine, 3 replicas, 32 clients, 10,000 keys and 100-byte values:

| Phase | Throughput | p50 | p99 |
|---|---|---|---|
| Preload (all writes) | 11,400 ops/s | 2.5 ms | 6.9 ms |
| Mixed, 50% reads | 12,900 ops/s | reads 1.7 ms, writes 3.2 ms | reads 2.3 ms, writes 4.1 ms |

Adding a sixth node right after gave 53% of keys a new owner (the expected R/(N+1) is 50%) and sent 17.7% of all copies (expected 1/(N+1) is 16.7%), in 0.4 s. A sample of 200 keys read back with none missing after the join and again after the leave.

Real networks add latency, so treat these numbers as an upper bound.
