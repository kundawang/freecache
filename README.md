# FreeCache - A cache library for Go with zero GC overhead and high concurrent performance.

Long lived objects in memory introduce expensive GC overhead, With FreeCache, you can cache unlimited number of objects in memory 
without increased latency and degraded throughput. 

[![Build Status](https://github.com/coocood/freecache/workflows/Test/badge.svg)](https://github.com/coocood/freecache/actions/workflows/test.yml)
[![GoCover](http://github.com/coocood/freecache/wiki/coverage.svg)](https://raw.githack.com/wiki/coocood/freecache/coverage.html)
[![GoDoc](https://godoc.org/github.com/coocood/freecache?status.svg)](https://godoc.org/github.com/coocood/freecache)

## Features

* Store hundreds of millions of entries
* Zero GC overhead
* High concurrent thread-safe access
* Pure Go implementation
* Expiration support
* Nearly LRU algorithm
* Strictly limited memory usage
* Come with a toy server that supports a few basic Redis commands with pipeline
* Iterator support
* Bounded, resumable prefix snapshots with stable, conflict-detected semantics

## Prefix snapshots

`NewPrefixSnapshot` exports every live entry whose key starts with a prefix as
a stable, bounded and resumable stream.

* **Stable.** A per-segment mutation-generation fence is captured at start. If
  any segment is written to, overwritten, touched, expired or evicted during
  the export, `Next` returns `ErrSnapshotConflict` instead of mixing
  export-time changes into the result.
* **Bounded.** Only one entry is materialized at a time into reusable buffers;
  peak extra memory is independent of the number of exported keys, and each
  segment lock is held for at most one entry.
* **Resumable.** `Checkpoint` returns an opaque, serializable position
  (`MarshalBinary`/`UnmarshalBinary`). After cancellation, conflict or a
  process restart, `ResumePrefixSnapshot` continues from the last committed
  entry without re-delivering or skipping committed items. Entries are visited
  in a deterministic `(segment, slot, hash16, key)` order.

```go
snap := cache.NewPrefixSnapshot([]byte("tenant:42:"))
defer snap.Close()
var entry freecache.SnapshotEntry
for {
    ok, err := snap.Next(ctx, &entry)
    if errors.Is(err, freecache.ErrSnapshotDone) {
        break
    }
    if errors.Is(err, freecache.ErrSnapshotConflict) {
        // Persist snap.Checkpoint() and resume later against the current state.
        break
    }
    if err != nil { // ctx canceled, etc.
        break
    }
    // entry.Key / entry.Value are valid only until the next call to Next.
    _ = entry
}
```

## Performance

Here is the benchmark result compares to built-in map, `Set` performance is about 2x faster than built-in map, `Get` performance is about 1/2x slower than built-in map. Since it is single threaded benchmark, in multi-threaded environment, 
FreeCache should be many times faster than single lock protected built-in map.

    BenchmarkCacheSet        3000000               446 ns/op
    BenchmarkMapSet          2000000               861 ns/op
    BenchmarkCacheGet        3000000               517 ns/op
    BenchmarkMapGet         10000000               212 ns/op

## Example Usage

```go
// In bytes, where 1024 * 1024 represents a single Megabyte, and 100 * 1024*1024 represents 100 Megabytes.
cacheSize := 100 * 1024 * 1024
cache := freecache.NewCache(cacheSize)
debug.SetGCPercent(20)
key := []byte("abc")
val := []byte("def")
expire := 60 // expire in 60 seconds
cache.Set(key, val, expire)
got, err := cache.Get(key)
if err != nil {
    fmt.Println(err)
} else {
    fmt.Printf("%s\n", got)
}
affected := cache.Del(key)
fmt.Println("deleted key ", affected)
fmt.Println("entry count ", cache.EntryCount())
```

## Notice

* Memory is preallocated.
* If you allocate large amount of memory, you may need to set `debug.SetGCPercent()`
to a much lower percentage to get a normal GC frequency.
* If you set a key to be expired in X seconds, e.g. using `cache.Set(key, val, X)`, 
the effective cache duration will be within this range: `(X-1, X] seconds`.
This is because that sub-second time at the moment will be ignored when calculating the
the expiration: for example, if the current time is 8:15::01.800 (800 milliseconds passed
since 8:15::01), the actual duration will be `X-800ms`.

## How it is done

FreeCache avoids GC overhead by reducing the number of pointers.
No matter how many entries stored in it, there are only 512 pointers.
The data set is sharded into 256 segments by the hash value of the key.
Each segment has only two pointers, one is the ring buffer that stores keys and values, 
the other one is the index slice which used to lookup for an entry.
Each segment has its own lock, so it supports high concurrent access.

## TODO

* Support dump to file and load from file.
* Support resize cache size at runtime.

## License

The MIT License
