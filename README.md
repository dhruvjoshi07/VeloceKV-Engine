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

## Requirements

- Java 21 (the FFM API is used in preview mode)
- Maven 3.8 or newer
- Redis CLI tools are optional but useful for integration testing

## Build

```bash
mvn clean package
```

The Maven compiler enables Java 21 preview APIs, and Surefire enables preview
and native access for tests.

## Run

```bash
java --enable-preview --enable-native-access=ALL-UNNAMED \
  --add-modules jdk.incubator.vector \
  -jar target/veloce-cache-0.1.0-SNAPSHOT.jar \
  --port 6379 --shards 8 --maxmemory 67108864 \
  --eviction allkeys-lru --data-dir ./data
```

For cluster mode, provide known peers using `--seeds host1:port1,host2:port2`
and configure the failure timeout with `--cluster-node-timeout 4000` (milliseconds).
Use `REPLICAOF <host> <port>` to follow a master, `REPLICAOF NO ONE` to promote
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

## Test

```bash
mvn test
redis-cli -p 6379 SET user:101 Dhruv
redis-cli -p 6379 GET user:101
redis-cli -p 6379 INFO
```
