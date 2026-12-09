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
- Strict `WRONGTYPE` responses for operations against incompatible value types

## Requirements

- Java 21 or newer
- Maven 3.8 or newer
- Redis CLI tools are optional but useful for integration testing

## Build

```bash
mvn clean package
```

## Run

```bash
java -jar target/veloce-cache-0.1.0-SNAPSHOT.jar --port 6379 --shards 8
```

## Test

```bash
mvn test
redis-cli -p 6379 SET user:101 Dhruv
redis-cli -p 6379 GET user:101
redis-cli -p 6379 INFO
```
