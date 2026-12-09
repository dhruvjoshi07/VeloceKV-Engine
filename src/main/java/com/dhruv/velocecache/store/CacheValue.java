package com.dhruv.velocecache.store;

import java.util.Deque;
import java.util.Map;
import java.util.Set;

public sealed interface CacheValue permits
        CacheValue.StringVal,
        CacheValue.ListVal,
        CacheValue.HashVal,
        CacheValue.SetVal,
        CacheValue.ZSetVal,
        CacheValue.StreamVal {

    record StringVal(String value) implements CacheValue {}
    record ListVal(Deque<String> list) implements CacheValue {}
    record HashVal(Map<String, String> map) implements CacheValue {}
    record SetVal(Set<String> set) implements CacheValue {}
    record ZSetVal(SkipListZSet zset) implements CacheValue {}
    record StreamVal(EventStream stream) implements CacheValue {}
}
