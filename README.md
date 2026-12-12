# VeloceKV-Engine

A Redis-compatible, sharded in-memory key-value server written in Java 21.

## Features

- RESP2 command parsing and pipelining support
- RESP3 `HELLO 3` map responses
- Linux epoll transport with Java NIO fallback
- Power-of-two CPU-sharded storage
- `SET`, `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `MSET`, `MGET`, `DBSIZE`, and `FLUSHALL`
- Lists: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`
- Hashes: `HSET`, `HGET`, `HDEL`, `HGETALL`
- Sets: `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`
- Sorted sets: `ZADD`, `ZRANGE`, `ZSCORE`, `ZRANK`, `ZREM`
- Optimistic transactions: `WATCH`, `MULTI`, `EXEC`, `DISCARD`
- Pub/Sub: `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`
- Event streams: `XADD`, `XLEN`, `XRANGE`, `XREAD`
- Strict `WRONGTYPE` responses for operations against incompatible value types
- Passive and background TTL expiry, estimated-memory limits, and LRU/LFU eviction
- RESP append-only logging and CRC32-checked binary snapshots
- SIMD-accelerated vector math, approximate HNSW vector search, and semantic prompt caching
- Asynchronous master-replica replication with partial/full synchronization and replica read-only mode
- Seed-based gossip heartbeats, failure detection, and majority-vote replica promotion

## Architecture

```mermaid
flowchart LR
    Redis[Redis-compatible clients] --> RESP[Netty RESP2/RESP3 server]
    RESP --> Handler[CommandHandler]
    Handler --> Store[ShardedStore]
    Handler --> AI[AI command service]
    Store --> Persist[AOF and RDB persistence]
    Handler --> Replication[ReplicationManager]
    Replication --> Replica[Replica nodes]
    Gossip[GossipClusterService] <--> GossipPeers[Cluster peers]
    Browser[Browser] <--> Studio[HTTP Studio and WebSocket CLI]
    Studio --> Handler
    Studio --> Metrics[/metrics and /api/status]
    Dashboard[React Studio] --> Studio
    Prometheus[Prometheus] --> Metrics
```

## Requirements

- Java 21 (the FFM API is used in preview mode)
- Maven 3.8 or newer
- Docker Compose v2 for the packaged multi-node deployment
- Node.js and npm for the Studio development server
- Redis CLI tools are optional but useful for integration testing

## Build

```bash
mvn clean package
```

The default build targets Java 21, enables preview APIs, and configures
Surefire with preview and native access for tests. On JDK 25, use
`mvn -Pjdk25 test`; that profile targets Java 25 bytecode and is not suitable
for a Java 21 runtime.

## Run

```bash
java --enable-preview --enable-native-access=ALL-UNNAMED \
  --add-modules jdk.incubator.vector \
  -jar target/veloce-cache-1.0.0.jar \
  --port 6379 --shards 8 --maxmemory 67108864 \
  --eviction allkeys-lru --data-dir ./data \
  --http-port 8080
```

The RESP server listens on `--port`; the Studio HTTP and WebSocket server
defaults to `127.0.0.1:8080`. Use `--http-host 0.0.0.0` only when remote access
is intended and protected by the deployment's network controls.

For cluster mode, provide known peers using `--seeds host1:port1,host2:port2`
and configure the failure timeout with `--cluster-node-timeout 4000` (milliseconds).
Use startup option `--replicaof <host> <port>` or command
`REPLICAOF <host> <port>` to follow a master, `REPLICAOF NO ONE` to promote
manually, and `CLUSTER MEET <host> <port>` to add a gossip peer at runtime.
Replicas reject client writes with `READONLY`; master writes are streamed to
connected replicas, with RDB full sync and backlog-based partial sync on reconnect.
Automatic promotion requires votes from a majority of the nodes known to the
cluster.

Available eviction policies are `allkeys-lru` (default), `volatile-lru`,
`allkeys-lfu`, and `noeviction`. Set `--maxmemory 0` for no configured limit.
The data directory stores `appendonly.aof` and `dump.rdb`; the AOF is used for
recovery when it contains commands, otherwise the RDB snapshot is loaded.
Vector indexes and semantic embeddings are in-memory. By default, semantic
embeddings use a deterministic hashing fallback; pass `--onnx-model-dir ./models`
to load `all-MiniLM-L6-v2.onnx` and `vocab.txt` for ONNX embeddings.
HNSW uses `M=16`, `efConstruction=200`, and `efSearch=100`; the search beam is
100 because the suggested value of 50 did not reach 90% recall in the 5,000-vector test.

Persistence commands include `SAVE`, `BGSAVE`, `LASTSAVE`, and `BGREWRITEAOF`.
Expiration commands include `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, and `PERSIST`;
`SET` supports `EX`, `PX`, `NX`, and `XX`.
Transactions use optimistic `WATCH` checks, Pub/Sub supports channel subscriptions,
and streams support explicit or generated IDs with range and replay reads.
Vector commands are `VADD`, `VSEARCH`, and `VDEL`; semantic caching uses
`SEMANTIC.SET prompt response [EX seconds]` and
`SEMANTIC.GET prompt [THRESHOLD value]`.

## Studio and telemetry

The embedded Studio serves:

- `GET /metrics` — Prometheus counters and gauges for command volume, live keys,
  estimated memory, evictions, replication role/offset, and vector indexes.
- `GET /api/status` — a JSON snapshot of this node and known gossip peers.
- `WS /ws/cli` — a browser terminal that sends commands through the server's
  normal command handler.

The WebSocket endpoint rejects non-loopback browser origins. Keep the HTTP
listener on loopback unless access is deliberately exposed behind appropriate
network controls.

To run the dashboard with Vite during development, start VeloceCache on its
default ports in one terminal and run:

```bash
npm --prefix studio ci
npm --prefix studio run dev
```

The dashboard is available at `http://127.0.0.1:5173/` and proxies API and
WebSocket requests to the local Studio server.

## Docker Compose

Build and start a master, two replicas, and Prometheus:

```bash
docker compose up --build
```

The Compose setup publishes RESP ports `6379`–`6381`, Studio ports
`8080`–`8082`, and Prometheus at `http://127.0.0.1:9090`. Its published ports
bind to host loopback. Data is persisted in named Docker volumes. To stop the
services while preserving data, run `docker compose down`.

## Benchmark

Local smoke benchmark on Windows 11, OpenJDK Temurin 25.0.1, and an Intel
Core i5-1240P. A small RESP TCP client sent 100,000 commands per operation
using 50 connections and a pipeline depth of 16; `SET` stored the 7-byte value
`payload`, and `GET` read those same keys. Results include local connection and
server overhead and are not a cross-machine comparison. The server used four
shards, the default persistence setup, and no configured memory limit:

| Operation | Commands | Elapsed | Throughput |
| --- | ---: | ---: | ---: |
| `SET` | 100,000 | 4.479 s | 22,325 ops/s |
| `GET` | 100,000 | 2.521 s | 39,671 ops/s |

`PING` returned `PONG` immediately after both runs. These are local smoke-test
figures, not results from `redis-benchmark`; repeat measurements on the target
deployment before using them for capacity planning.

## Test

```bash
# On JDK 21
mvn test

# On JDK 25
mvn -Pjdk25 test

redis-cli -p 6379 SET user:101 Dhruv
redis-cli -p 6379 GET user:101
redis-cli -p 6379 INFO
```
