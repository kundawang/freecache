package freecache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// drainSnapshot consumes a snapshot fully and returns copies of every
// delivered entry, ordered as delivered.
func drainSnapshot(t *testing.T, snap *PrefixSnapshot) []SnapshotEntry {
	t.Helper()
	var out []SnapshotEntry
	ctx := context.Background()
	var entry SnapshotEntry
	for {
		ok, err := snap.Next(ctx, &entry)
		if errors.Is(err, ErrSnapshotDone) {
			return out
		}
		if err != nil {
			t.Fatalf("unexpected snapshot error: %v", err)
		}
		if !ok {
			t.Fatal("Next returned no entry and no error")
		}
		// Copy because SnapshotEntry slices are only valid until the next Next.
		out = append(out, SnapshotEntry{
			Key:      append([]byte(nil), entry.Key...),
			Value:    append([]byte(nil), entry.Value...),
			ExpireAt: entry.ExpireAt,
		})
	}
}

// expectedOrder returns entries sorted in the snapshot's deterministic order:
// (segID, slotID, hash16, key).
func snapshotKeyOrder(a, b string) int {
	ha := hashFunc([]byte(a))
	hb := hashFunc([]byte(b))
	sa, sb := int(ha&segmentAndOpVal), int(hb&segmentAndOpVal)
	if sa != sb {
		if sa < sb {
			return -1
		}
		return 1
	}
	la, lb := int(uint8(ha>>8)), int(uint8(hb>>8))
	if la != lb {
		if la < lb {
			return -1
		}
		return 1
	}
	ha16, hb16 := uint16(ha>>16), uint16(hb>>16)
	if ha16 != hb16 {
		if ha16 < hb16 {
			return -1
		}
		return 1
	}
	return strings.Compare(a, b)
}

func expectedOrder(entries map[string][]byte) []string {
	type loc struct {
		key    string
		segID  int
		slotID int
		hash16 uint16
	}
	locs := make([]loc, 0, len(entries))
	for k := range entries {
		h := hashFunc([]byte(k))
		locs = append(locs, loc{
			key:    k,
			segID:  int(h & segmentAndOpVal),
			slotID: int(uint8(h >> 8)),
			hash16: uint16(h >> 16),
		})
	}
	sort.Slice(locs, func(i, j int) bool {
		a, b := locs[i], locs[j]
		if a.segID != b.segID {
			return a.segID < b.segID
		}
		if a.slotID != b.slotID {
			return a.slotID < b.slotID
		}
		if a.hash16 != b.hash16 {
			return a.hash16 < b.hash16
		}
		return a.key < b.key
	})
	keys := make([]string, len(locs))
	for i, l := range locs {
		keys[i] = l.key
	}
	return keys
}

func TestPrefixSnapshotBasic(t *testing.T) {
	cache := NewCache(4 * 1024 * 1024)
	prefix := "tenant:42:"
	reference := make(map[string][]byte)
	// Prefix keys spread across many segments.
	for i := 0; i < 5000; i++ {
		k := []byte(fmt.Sprintf("%skey-%06d", prefix, i))
		v := []byte(fmt.Sprintf("value-%06d", i))
		if err := cache.Set(k, v, 0); err != nil {
			t.Fatal(err)
		}
		reference[string(k)] = v
	}
	// Out-of-prefix keys must never appear.
	for i := 0; i < 1000; i++ {
		k := []byte(fmt.Sprintf("other:%06d", i))
		if err := cache.Set(k, []byte("x"), 0); err != nil {
			t.Fatal(err)
		}
	}

	snap := cache.NewPrefixSnapshot([]byte(prefix))
	got := drainSnapshot(t, snap)
	if len(got) != len(reference) {
		t.Fatalf("coverage mismatch: got %d, want %d", len(got), len(reference))
	}

	// 1. Key/value/coverage correctness against the independent prefix table.
	seen := make(map[string]bool, len(got))
	var prevKey string
	prevSeg, prevSlot, prevHash := -1, -1, uint16(0)
	for _, e := range got {
		ks := string(e.Key)
		if !strings.HasPrefix(ks, prefix) {
			t.Fatalf("non-prefix key leaked: %q", ks)
		}
		if seen[ks] {
			t.Fatalf("duplicate key delivered: %q", ks)
		}
		seen[ks] = true
		want, ok := reference[ks]
		if !ok {
			t.Fatalf("unexpected key %q", ks)
		}
		if !bytes.Equal(want, e.Value) {
			t.Fatalf("value mismatch for %q: got %q want %q", ks, e.Value, want)
		}
		// 2. Deterministic (segID, slotID, hash16, key) ordering.
		h := hashFunc(e.Key)
		segID := int(h & segmentAndOpVal)
		slotID := int(uint8(h >> 8))
		hash16 := uint16(h >> 16)
		if prevSeg != -1 {
			if segID < prevSeg ||
				(segID == prevSeg && slotID < prevSlot) ||
				(segID == prevSeg && slotID == prevSlot && hash16 < prevHash) ||
				(segID == prevSeg && slotID == prevSlot && hash16 == prevHash && ks <= prevKey) {
				t.Fatalf("ordering violated at %q after %q", ks, prevKey)
			}
		}
		prevSeg, prevSlot, prevHash, prevKey = segID, slotID, hash16, ks
	}

	// Cross-check against the independently computed expected order.
	wantKeys := expectedOrder(reference)
	if len(wantKeys) != len(got) {
		t.Fatalf("expected order length %d != got %d", len(wantKeys), len(got))
	}
	for i, wk := range wantKeys {
		if wk != string(got[i].Key) {
			t.Fatalf("order mismatch at %d: got %q want %q", i, got[i].Key, wk)
		}
	}

	// Exhausted snapshot keeps returning ErrSnapshotDone.
	var doneEntry SnapshotEntry
	if _, err := snap.Next(context.Background(), &doneEntry); !errors.Is(err, ErrSnapshotDone) {
		t.Fatalf("want ErrSnapshotDone, got %v", err)
	}
	if !snap.Checkpoint().Done {
		t.Fatal("checkpoint should report Done")
	}
	snap.Close()
}

func TestPrefixSnapshotEmptyAndNilPrefix(t *testing.T) {
	cache := NewCache(1024 * 1024)
	snap := cache.NewPrefixSnapshot([]byte("missing:"))
	if got := drainSnapshot(t, snap); len(got) != 0 {
		t.Fatalf("empty prefix export should have 0 entries, got %d", len(got))
	}

	for i := 0; i < 200; i++ {
		if err := cache.Set([]byte(fmt.Sprintf("k%d", i)), []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
	}
	full := cache.NewPrefixSnapshot(nil)
	all := drainSnapshot(t, full)
	if len(all) != 200 {
		t.Fatalf("nil prefix should export whole cache: got %d want 200", len(all))
	}
}

func TestPrefixSnapshotOverwriteAndTTL(t *testing.T) {
	cache := NewCache(1024 * 1024)
	key := []byte("p:ow")
	// Force both in-place and relocation overwrites.
	cache.Set(key, []byte("v0"), 0)
	cache.Set(key, []byte("v1-bigger-value"), 10)
	cache.Set(key, []byte("v2"), 10)
	cache.Set(key, []byte("v3-much-much-bigger-value-again"), 10)

	snap := cache.NewPrefixSnapshot([]byte("p:"))
	got := drainSnapshot(t, snap)
	if len(got) != 1 {
		t.Fatalf("overwritten key must appear exactly once, got %d", len(got))
	}
	if string(got[0].Value) != "v3-much-much-bigger-value-again" {
		t.Fatalf("snapshot must see latest overwrite, got %q", got[0].Value)
	}
	if got[0].ExpireAt == 0 {
		t.Fatal("expiring entry should carry non-zero ExpireAt")
	}
}

// TestPrefixSnapshotExpirationFiltered uses a fully controlled clock so the
// result is deterministic and independent of wall-clock scheduling jitter.
func TestPrefixSnapshotExpirationFiltered(t *testing.T) {
	var now uint32 = 10000
	timer := new(mockTimer)
	timer.SetNowCallback(func() uint32 { return now })
	cache := NewCacheCustomTimer(1024*1024, timer)

	if err := cache.Set([]byte("p:live"), []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	if err := cache.Set([]byte("p:gone"), []byte("x"), 10); err != nil {
		t.Fatal(err)
	}

	// Before expiry: both entries are visible.
	before := drainSnapshot(t, cache.NewPrefixSnapshot([]byte("p:")))
	if len(before) != 2 {
		t.Fatalf("before expiry want 2 entries, got %d", len(before))
	}

	// Advance the controlled clock strictly past expireAt (10000 + 10).
	now = 10011
	after := drainSnapshot(t, cache.NewPrefixSnapshot([]byte("p:")))
	if len(after) != 1 || string(after[0].Key) != "p:live" {
		t.Fatalf("after expiry want only p:live, got %v", after)
	}
}

func TestPrefixSnapshotStableUnderWrites(t *testing.T) {
	cache := NewCache(8 * 1024 * 1024)
	prefix := []byte("s:")
	for i := 0; i < 3000; i++ {
		if err := cache.Set([]byte(fmt.Sprintf("s:%06d", i)), []byte("old"), 0); err != nil {
			t.Fatal(err)
		}
	}

	// Take the snapshot fence, then mutate a not-yet-scanned segment while the
	// export is in progress. The snapshot must either deliver a consistent
	// T0 view (if the mutation lands on an already scanned segment) or fail
	// with ErrSnapshotConflict — never silently mix the new write in.
	snap := cache.NewPrefixSnapshot(prefix)
	ctx := context.Background()

	var delivered []SnapshotEntry
	conflicted := false
	var entry SnapshotEntry
	for i := 0; ; i++ {
		ok, err := snap.Next(ctx, &entry)
		if errors.Is(err, ErrSnapshotDone) {
			break
		}
		if errors.Is(err, ErrSnapshotConflict) {
			conflicted = true
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatal("Next returned no entry and no error")
		}
		delivered = append(delivered, SnapshotEntry{
			Key:   append([]byte(nil), entry.Key...),
			Value: append([]byte(nil), entry.Value...),
		})
		if i == 100 {
			// Mutate keys landing in a high segment that cannot have been
			// scanned yet (scanning proceeds segID 0 -> 255).
			for j := 0; j < 50; j++ {
				cache.Set([]byte(fmt.Sprintf("s:%06d", 1000+j)), []byte("NEW"), 0)
			}
			// Also insert a brand-new prefixed key during the export.
			cache.Set([]byte("s:brand-new-during-export"), []byte("NEW"), 0)
		}
	}

	if conflicted {
		// Contract: checkpoint stays resumable and committed entries are intact.
		cp := snap.Checkpoint()
		if cp.Done {
			t.Fatal("conflicted snapshot must not be marked Done")
		}
		resumed, err := cache.ResumePrefixSnapshot(cp)
		if err != nil {
			t.Fatalf("resume after conflict: %v", err)
		}
		rest := drainSnapshot(t, resumed)
		// No overlap between pre-conflict and post-resume keys.
		committed := make(map[string]bool, len(delivered))
		for _, e := range delivered {
			committed[string(e.Key)] = true
		}
		for _, e := range rest {
			if committed[string(e.Key)] {
				t.Fatalf("resume re-delivered committed key %q", e.Key)
			}
		}
		// Every entry positioned strictly after the cursor must be covered.
		// A brand-new key hashing into an already-committed segment belongs
		// to the post-conflict state and is outside the resume contract; the
		// 3000 original keys after the cursor are the resumable universe.
		cursorKey := string(cp.Key)
		covered := make(map[string]bool, len(delivered)+len(rest))
		for _, e := range delivered {
			covered[string(e.Key)] = true
		}
		for _, e := range rest {
			covered[string(e.Key)] = true
		}
		var missingAfterCursor int
		for i := 0; i < 3000; i++ {
			k := fmt.Sprintf("s:%06d", i)
			if covered[k] {
				continue
			}
			// Missing is only acceptable when the key sorts before the cursor,
			// i.e. it was not part of the resumable suffix.
			if snapshotKeyOrder(k, cursorKey) > 0 {
				missingAfterCursor++
			}
		}
		if missingAfterCursor != 0 {
			t.Fatalf("resume lost %d entries positioned after the cursor", missingAfterCursor)
		}
		return
	}

	// No conflict: every delivered value must be the T0 value ("old"), never
	// "NEW", and the new key must not appear.
	if len(delivered) != 3000 {
		t.Fatalf("stable snapshot coverage: got %d want 3000", len(delivered))
	}
	for _, e := range delivered {
		if string(e.Key) == "s:brand-new-during-export" {
			t.Fatal("key inserted during export must not appear in a stable snapshot")
		}
		if !bytes.Equal(e.Value, []byte("old")) {
			t.Fatalf("snapshot mixed in a concurrent write: %q=%q", e.Key, e.Value)
		}
	}
}

func TestPrefixSnapshotCancelAndResume(t *testing.T) {
	cache := NewCache(4 * 1024 * 1024)
	const total = 8000
	for i := 0; i < total; i++ {
		k := []byte(fmt.Sprintf("c:%06d", i))
		if err := cache.Set(k, []byte(fmt.Sprintf("v%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}

	snap := cache.NewPrefixSnapshot([]byte("c:"))
	ctx, cancel := context.WithCancel(context.Background())
	var first []SnapshotEntry
	var entry SnapshotEntry
	for i := 0; i < 2500; i++ {
		ok, err := snap.Next(ctx, &entry)
		if err != nil {
			t.Fatalf("unexpected error before cancel: %v", err)
		}
		if !ok {
			t.Fatal("Next returned no entry and no error")
		}
		first = append(first, SnapshotEntry{
			Key:   append([]byte(nil), entry.Key...),
			Value: append([]byte(nil), entry.Value...),
		})
	}
	cancel()
	// Next call after cancel must surface context.Canceled, checkpoint survives.
	if _, err := snap.Next(ctx, &entry); !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	cp := snap.Checkpoint()
	snap.Close()

	// Serialize -> deserialize simulates a process restart.
	raw, err := cp.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var restarted SnapshotCheckpoint
	if err := restarted.UnmarshalBinary(raw); err != nil {
		t.Fatal(err)
	}

	resumed, err := cache.ResumePrefixSnapshot(&restarted)
	if err != nil {
		t.Fatal(err)
	}
	second := drainSnapshot(t, resumed)

	all := append(first, second...)
	if len(all) != total {
		t.Fatalf("resume coverage: %d+%d=%d want %d", len(first), len(second), len(all), total)
	}
	seen := make(map[string]bool, total)
	for i, e := range all {
		if seen[string(e.Key)] {
			t.Fatalf("duplicate delivery across resume at %d: %q", i, e.Key)
		}
		seen[string(e.Key)] = true
		ks := string(e.Key)
		var idx int
		if _, err := fmt.Sscanf(ks, "c:%06d", &idx); err != nil {
			t.Fatalf("parse key %q: %v", ks, err)
		}
		want := []byte(fmt.Sprintf("v%d", idx))
		if !bytes.Equal(e.Value, want) {
			t.Fatalf("value mismatch for %q: got %q want %q", e.Key, e.Value, want)
		}
	}
}

func TestPrefixSnapshotResumeAtEveryBoundary(t *testing.T) {
	// Stress the cursor: restart after every single entry. This exercises
	// slot-internal skips, slot boundaries and segment boundaries uniformly.
	cache := NewCache(4 * 1024 * 1024)
	const total = 1500
	reference := make(map[string][]byte, total)
	for i := 0; i < total; i++ {
		k := []byte(fmt.Sprintf("b:%06d", i))
		v := []byte(fmt.Sprintf("v%d", i))
		if err := cache.Set(k, v, 0); err != nil {
			t.Fatal(err)
		}
		reference[string(k)] = v
	}

	var cp *SnapshotCheckpoint
	seen := make(map[string]bool, total)
	for steps := 0; ; steps++ {
		var snap *PrefixSnapshot
		var err error
		if cp == nil {
			snap = cache.NewPrefixSnapshot([]byte("b:"))
		} else {
			snap, err = cache.ResumePrefixSnapshot(cp)
			if err != nil {
				t.Fatal(err)
			}
		}
		var entry SnapshotEntry
		ok, nextErr := snap.Next(context.Background(), &entry)
		if errors.Is(nextErr, ErrSnapshotDone) {
			break
		}
		if nextErr != nil {
			t.Fatalf("step %d: %v", steps, nextErr)
		}
		if !ok {
			t.Fatal("Next returned no entry and no error")
		}
		ks := string(entry.Key)
		if seen[ks] {
			t.Fatalf("duplicate after resume: %q", ks)
		}
		seen[ks] = true
		if !bytes.Equal(entry.Value, reference[ks]) {
			t.Fatalf("wrong value for %q", ks)
		}
		cp = snap.Checkpoint()
		snap.Close()
		if steps > total+10 {
			t.Fatal("resume loop did not terminate")
		}
	}
	if len(seen) != total {
		t.Fatalf("cursor resume lost entries: got %d want %d", len(seen), total)
	}
}

func TestPrefixSnapshotCheckpointValidation(t *testing.T) {
	cache := NewCache(1024 * 1024)

	bad := &SnapshotCheckpoint{SegID: segmentCount}
	if _, err := cache.ResumePrefixSnapshot(bad); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatalf("out-of-range segID: got %v", err)
	}
	bad = &SnapshotCheckpoint{SegID: 0, SlotID: 256}
	if _, err := cache.ResumePrefixSnapshot(bad); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatalf("out-of-range slotID: got %v", err)
	}

	cp := cache.NewPrefixSnapshot([]byte("p:")).Checkpoint()
	raw, err := cp.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt magic and payload.
	raw[0] ^= 0xFF
	var dec SnapshotCheckpoint
	if err := dec.UnmarshalBinary(raw); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatalf("corrupt magic: got %v", err)
	}
	short := make([]byte, 10)
	if err := dec.UnmarshalBinary(short); !errors.Is(err, ErrCheckpointInvalid) {
		t.Fatalf("truncated payload: got %v", err)
	}
}

func TestPrefixSnapshotConcurrentWithReaders(t *testing.T) {
	cache := NewCache(8 * 1024 * 1024)
	const total = 10000
	for i := 0; i < total; i++ {
		if err := cache.Set([]byte(fmt.Sprintf("r:%06d", i)), []byte(fmt.Sprintf("v%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	// Readers and TTL probes must keep working unchanged during export.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					cache.Get([]byte(fmt.Sprintf("r:%06d", int(time.Now().UnixNano())%total)))
					cache.TTL([]byte(fmt.Sprintf("r:%06d", int(time.Now().UnixNano())%total)))
				}
			}
		}()
	}

	snap := cache.NewPrefixSnapshot([]byte("r:"))
	got := drainSnapshot(t, snap)
	close(stop)
	wg.Wait()

	if len(got) != total {
		t.Fatalf("coverage under concurrent readers: got %d want %d", len(got), total)
	}
}

// TestPrefixSnapshotDetectsEviction fills a small cache so that further writes
// force LRU eviction during an export. The snapshot must surface
// ErrSnapshotConflict instead of silently skipping an evicted entry or mixing
// the replacement in, and the checkpoint must remain resumable.
func TestPrefixSnapshotDetectsEviction(t *testing.T) {
	// Tight cache so a handful of large new entries trigger evacuation.
	cache := NewCache(512 * 1024)
	prefix := []byte("e:")
	for i := 0; i < 4000; i++ {
		if err := cache.Set(
			[]byte(fmt.Sprintf("e:%05d", i)),
			bytes.Repeat([]byte{'a'}, 64), 0); err != nil {
			t.Fatal(err)
		}
	}

	snap := cache.NewPrefixSnapshot(prefix)
	ctx := context.Background()
	var entry SnapshotEntry
	sawConflict := false
	for i := 0; ; i++ {
		ok, err := snap.Next(ctx, &entry)
		if errors.Is(err, ErrSnapshotDone) {
			break
		}
		if errors.Is(err, ErrSnapshotConflict) {
			sawConflict = true
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatal("Next returned no entry and no error")
		}
		if i == 50 {
			// Force pressure: enough oversized writes to evict live entries.
			for j := 0; j < 200; j++ {
				if err := cache.Set(
					[]byte(fmt.Sprintf("e:pressure-%05d", j)),
					bytes.Repeat([]byte{'z'}, 96), 0); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if !sawConflict {
		t.Fatal("expected ErrSnapshotConflict when eviction occurs during export")
	}
	if cache.EvacuateCount() == 0 {
		t.Fatal("test setup should have caused at least one eviction")
	}
	// The checkpoint stays a valid, resumable position.
	cp := snap.Checkpoint()
	resumed, err := cache.ResumePrefixSnapshot(cp)
	if err != nil {
		t.Fatalf("resume after eviction conflict: %v", err)
	}
	rest := drainSnapshot(t, resumed)
	committed := map[string]bool{}
	// Re-walk nothing here; just guarantee the resumed run terminates and
	// never re-delivers the cursor key.
	for _, e := range rest {
		if committed[string(e.Key)] {
			t.Fatalf("duplicate resumed key %q", e.Key)
		}
		committed[string(e.Key)] = true
		if cp.Started && string(e.Key) == string(cp.Key) {
			t.Fatalf("resume re-delivered cursor key %q", e.Key)
		}
	}
}

// TestPrefixSnapshotReadOnly proves the snapshot machinery leaves Set/Get/TTL/
// TouchedCount and eviction semantics untouched: snapshots are read-only and
// never mutate counters or entry state.
func TestPrefixSnapshotReadOnly(t *testing.T) {
	cache := NewCache(2 * 1024 * 1024)
	if cache.TouchedCount() != 0 || cache.OverwriteCount() != 0 ||
		cache.HitCount() != 0 || cache.MissCount() != 0 || cache.EntryCount() != 0 {
		t.Fatal("counters should start at zero")
	}
	for i := 0; i < 1000; i++ {
		if err := cache.Set([]byte(fmt.Sprintf("k:%d", i)), []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
	}
	beforeEntryCount := cache.EntryCount()
	beforeHits := cache.HitCount()

	snap := cache.NewPrefixSnapshot([]byte("k:"))
	var e SnapshotEntry
	exported := 0
	for {
		ok, err := snap.Next(context.Background(), &e)
		if errors.Is(err, ErrSnapshotDone) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatal("Next returned no entry and no error")
		}
		exported++
	}
	if int64(exported) != beforeEntryCount {
		t.Fatalf("exported %d != entry count %d", exported, beforeEntryCount)
	}
	if cache.EntryCount() != beforeEntryCount {
		t.Fatal("snapshot changed EntryCount")
	}
	if cache.HitCount() != beforeHits {
		t.Fatal("snapshot must not register hits (must be peek-like)")
	}
	if cache.TouchedCount() != 0 || cache.OverwriteCount() != 0 {
		t.Fatal("snapshot mutated touch/overwrite counters")
	}

	// Set/Get/TTL/Touch still behave after a snapshot.
	if err := cache.Set([]byte("k:new"), []byte("nv"), 100); err != nil {
		t.Fatal(err)
	}
	got, err := cache.Get([]byte("k:new"))
	if err != nil || !bytes.Equal(got, []byte("nv")) {
		t.Fatalf("Get after snapshot broken: %q %v", got, err)
	}
	if ttl, err := cache.TTL([]byte("k:new")); err != nil || ttl == 0 {
		t.Fatalf("TTL after snapshot broken: %d %v", ttl, err)
	}
	if cache.TouchedCount() != 0 {
		t.Fatal("Get must not increment TouchedCount")
	}
	if err := cache.Touch([]byte("k:new"), 50); err != nil {
		t.Fatal(err)
	}
	if cache.TouchedCount() != 1 {
		t.Fatalf("TouchedCount want 1, got %d", cache.TouchedCount())
	}
}

func BenchmarkPrefixSnapshot250k(b *testing.B) {
	const total = 250000
	cache := NewCache(256 * 1024 * 1024)
	debug.SetGCPercent(10)
	prefix := []byte("bench:")
	for i := 0; i < total; i++ {
		k := []byte(fmt.Sprintf("bench:key-%07d", i))
		v := []byte(fmt.Sprintf("bench-val-%07d", i))
		if err := cache.Set(k, v, 0); err != nil {
			b.Fatal(err)
		}
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		snap := cache.NewPrefixSnapshot(prefix)
		var entry SnapshotEntry
		count := 0
		for {
			ok, err := snap.Next(ctx, &entry)
			if errors.Is(err, ErrSnapshotDone) {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
			if !ok || !bytes.HasPrefix(entry.Key, prefix) {
				b.Fatal("bad entry")
			}
			count++
		}
		if count != total {
			b.Fatalf("coverage: %d != %d", count, total)
		}
		snap.Close()
	}
}

// TestPrefixSnapshotBoundedMemory verifies the memory gate: exporting 250k
// high-density prefix keys must retain less than 12MiB of additional live
// heap at every sampled checkpoint, including forced-GC midpoints that expose
// the true retained set rather than uncollected transient garbage.
func TestPrefixSnapshotBoundedMemory(t *testing.T) {
	const total = 250000
	cache := NewCache(256 * 1024 * 1024)
	prefix := []byte("bench:")
	for i := 0; i < total; i++ {
		if err := cache.Set(
			[]byte(fmt.Sprintf("bench:key-%07d", i)),
			[]byte(fmt.Sprintf("bench-val-%07d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	snap := cache.NewPrefixSnapshot(prefix)
	ctx := context.Background()
	var entry SnapshotEntry
	var peakLive uint64
	count := 0
	for {
		ok, err := snap.Next(ctx, &entry)
		if errors.Is(err, ErrSnapshotDone) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatal("Next returned no entry and no error")
		}
		count++
		if count%(total/10) == 0 {
			runtime.GC()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			if d := m.HeapAlloc - base.HeapAlloc; d > peakLive {
				peakLive = d
			}
		}
	}
	snap.Close()
	t.Logf("exported=%d peak additional live heap=%d bytes (%.4f MiB, gate 12 MiB)",
		count, peakLive, float64(peakLive)/1048576)
	if count != total {
		t.Fatalf("coverage: %d != %d", count, total)
	}
	if peakLive > 12*1048576 {
		t.Fatalf("peak additional memory %d bytes exceeds 12MiB gate", peakLive)
	}
}
