package com.dhruv.velocecache.store;

public class OutOfMemoryCommandException extends RuntimeException {
    public OutOfMemoryCommandException() {
        super("OOM command not allowed when used memory > 'maxmemory'");
    }
}
