package freecache

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"unsafe"
)

// Snapshot ordering is fully deterministic: entries are visited segment by
// segment (0..255); within a segment slot by slot (0..255); within a slot in
// ascending (hash16, key) order, which is exactly the physical ordering of the
// slot's entry pointer array.
const (
	// snapshotKeyBufCap is the initial capacity of the reusable key buffer.
	snapshotKeyBufCap = 256
	// snapshotValBufCap is the initial capacity of the reusable value buffer.
	// Larger entries grow the buffer once; the buffer is reused afterwards, so
	// peak extra memory stays bounded by the single largest entry plus one
	// pointer-array walk state, regardless of the export size.
	snapshotValBufCap = 4096

	snapshotCheckpointMagic   = uint32(0x46435331) // "FCS1"
	snapshotCheckpointVersion = uint16(1)
	// Fixed header: magic(4) + version(2) + prefixLen(2) + segID(4) +
	// slotID(2) + hash16(2) + flags(1) + keyLen(2) = 19 bytes.
	snapshotCheckpointHeaderLen = 19
)

var (
	// ErrSnapshotConflict means a segment was mutated after the snapshot
	// fence was captured. The checkpoint returned by Checkpoint remains valid
	// and can be passed to ResumePrefixSnapshot to continue from the last
	// committed position against the current cache state.
	ErrSnapshotConflict = errors.New("freecache: prefix snapshot conflict, segment mutated during export")
	// ErrCheckpointInvalid means a checkpoint is malformed, out of range, or
	// comes from an incompatible version.
	ErrCheckpointInvalid = errors.New("freecache: invalid snapshot checkpoint")
	// ErrSnapshotDone means the snapshot has delivered every matching entry.
	ErrSnapshotDone = errors.New("freecache: prefix snapshot complete")
)

// SnapshotEntry is one key/value pair delivered by a prefix snapshot.
//
// Key and Value are valid only until the next call to Next: they are backed
// by the snapshotter's reusable scratch buffers and must be copied if they
// need to outlive the iteration step. ExpireAt follows the same convention as
// Entry.ExpireAt: zero means the entry never expires.
type SnapshotEntry struct {
	Key      []byte
	Value    []byte
	ExpireAt uint32
}

// SnapshotCheckpoint is an opaque, serializable resume position. It records
// the key prefix, the per-segment mutation-generation fence captured when the
// snapshot (or its latest resume) started, and the cursor of the last
// committed entry. A checkpoint with Done == true has no more entries.
type SnapshotCheckpoint struct {
	Prefix []byte
	// Fence holds the mutation generation of every segment at snapshot start.
	Fence [segmentCount]uint64
	// Position of the last committed entry. Entries strictly after
	// (SegID, SlotID, Hash16, Key) remain to be delivered.
	SegID  int
	SlotID int
	Hash16 uint16
	Key    []byte
	// Started reports whether the cursor is positioned after at least one
	// committed entry. When false, scanning begins at the very first entry.
	Started bool
	Done    bool
}

// PrefixSnapshot is a bounded, resumable snapshot of all live entries whose
// keys start with a fixed prefix.
//
// Stability: a snapshot captures a per-segment mutation-generation fence at
// construction. Each segment is scanned under its own lock in deterministic
// (slot, hash16, key) order; if any segment changed since the fence was
// captured, Next returns ErrSnapshotConflict rather than mixing writes made
// during the export into the result. With no concurrent mutations, the
// delivered set is exactly the set of live, non-expired, prefix-matching
// entries at snapshot start, including their values and overwrite state.
//
// Bounded resources: only one entry is materialized at a time into reusable
// scratch buffers, and the segment lock is released after every delivered
// entry. Peak extra memory is bounded by the largest single entry,
// independent of how many keys are exported.
//
// Resume: after cancellation, conflict or a process restart, Checkpoint
// returns an opaque position that can be serialized and later passed to
// ResumePrefixSnapshot. Every delivered entry is committed to the checkpoint
// before it is returned, so a resume never re-delivers or skips a committed
// entry.
type PrefixSnapshot struct {
	cache  *Cache
	prefix []byte
	fence  [segmentCount]uint64

	// Cursor: last committed position.
	segID   int
	slotID  int
	hash16  uint16
	key     []byte
	started bool
	done    bool

	// Walk state: the segment/slot currently being scanned and the pointer
	// index within that slot at which the next candidate is read.
	walkSegID  int
	walkSlotID int
	walkPtrIdx int

	// Reusable single-entry scratch storage.
	keyBuf []byte
	valBuf []byte
}

// NewPrefixSnapshot starts a stable, bounded snapshot of every entry whose
// key starts with prefix. An empty/nil prefix exports the whole cache.
func (cache *Cache) NewPrefixSnapshot(prefix []byte) *PrefixSnapshot {
	snap := &PrefixSnapshot{
		cache:  cache,
		prefix: append([]byte(nil), prefix...),
		keyBuf: make([]byte, 0, snapshotKeyBufCap),
		valBuf: make([]byte, 0, snapshotValBufCap),
	}
	cache.captureFence(&snap.fence)
	return snap
}

// ResumePrefixSnapshot restarts a snapshot from a checkpoint previously
// obtained from Checkpoint (possibly in another process, after
// deserialization). The prefix embedded in the checkpoint defines the export
// scope.
//
// Resume re-captures the mutation-generation fence for the segments not yet
// committed, so entries delivered before the interruption keep their original
// snapshot guarantees while the remaining segments are exported against the
// current cache state.
func (cache *Cache) ResumePrefixSnapshot(cp *SnapshotCheckpoint) (*PrefixSnapshot, error) {
	if cp == nil || cp.SegID < 0 || cp.SegID >= segmentCount ||
		cp.SlotID < 0 || cp.SlotID > 255 {
		return nil, ErrCheckpointInvalid
	}
	snap := &PrefixSnapshot{
		cache:   cache,
		prefix:  append([]byte(nil), cp.Prefix...),
		segID:   cp.SegID,
		slotID:  cp.SlotID,
		hash16:  cp.Hash16,
		key:     append([]byte(nil), cp.Key...),
		keyBuf:  make([]byte, 0, snapshotKeyBufCap),
		valBuf:  make([]byte, 0, snapshotValBufCap),
		started: cp.Started,
		done:    cp.Done,
	}
	if cp.Done {
		snap.walkSegID = segmentCount
	} else {
		// Resume the walk at the cursor position; nextEntry skips everything
		// up to and including the cursor entry.
		snap.walkSegID = cp.SegID
		snap.walkSlotID = cp.SlotID
	}
	cache.captureFence(&snap.fence)
	if cp.Started {
		// Segments strictly before the cursor segment were fully committed
		// under a previous fence. Preserve their historical fence values;
		// they are never re-scanned, and the preserved generations keep the
		// checkpoint round-trippable.
		for i := 0; i < cp.SegID; i++ {
			snap.fence[i] = cp.Fence[i]
		}
	}
	return snap, nil
}

// captureFence records the current mutation generation of every segment. The
// loads are atomic; a concurrent mutation can only push a generation above
// the captured value, which the per-segment locked recheck will detect.
func (cache *Cache) captureFence(fence *[segmentCount]uint64) {
	for i := range cache.segments {
		fence[i] = atomic.LoadUint64(&cache.segments[i].mutGen)
	}
}

// Next fills entry with the next key/value pair in deterministic order and
// returns true. It returns false when every matching entry has been
// delivered (ErrSnapshotDone), the stability fence was violated
// (ErrSnapshotConflict, the checkpoint remains resumable), or the context is
// canceled before the next entry could be committed (ctx.Err()).
//
// The Key and Value slices written into entry are backed by the snapshotter's
// reusable scratch buffers and are only valid until the next call to Next;
// copy them if they need to outlive the iteration step.
func (snap *PrefixSnapshot) Next(ctx context.Context, entry *SnapshotEntry) (bool, error) {
	if entry == nil {
		return false, ErrCheckpointInvalid
	}
	if snap.done {
		return false, ErrSnapshotDone
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	for {
		if snap.walkSegID >= segmentCount {
			snap.done = true
			return false, ErrSnapshotDone
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		advanced, err := snap.nextEntry(ctx, entry)
		if err != nil {
			return false, err
		}
		if !advanced {
			// Segment fully scanned: move to the next one.
			snap.walkSegID++
			snap.walkSlotID = 0
			snap.walkPtrIdx = 0
			continue
		}
		if entry.Key == nil {
			// Candidate skipped (expired or prefix mismatch); keep walking.
			continue
		}
		return true, nil
	}
}

// nextEntry reads exactly one candidate under the current segment lock and
// advances the walk state. advanced is false when the segment has been fully
// scanned. On a skipped candidate advanced is true with entry.Key left nil;
// on a delivered entry the cursor is committed and entry is populated.
func (snap *PrefixSnapshot) nextEntry(ctx context.Context, entry *SnapshotEntry) (advanced bool, err error) {
	entry.Key = nil
	entry.Value = nil
	entry.ExpireAt = 0
	segID := snap.walkSegID
	cache := snap.cache
	cache.locks[segID].Lock()
	defer cache.locks[segID].Unlock()

	seg := &cache.segments[segID]
	if gen := atomic.LoadUint64(&seg.mutGen); gen != snap.fence[segID] {
		// Segment mutated since the fence was captured. Abort before
		// delivering anything from it; nothing committed so far is affected
		// because segments are processed in order under their own fences.
		return false, ErrSnapshotConflict
	}
	now := seg.timer.Now()

	// Resume skip: within the cursor segment, ignore every entry up to and
	// including the cursor on the first slot visited.
	skipWithinSlot := snap.started && snap.segID == segID &&
		snap.walkSlotID == snap.slotID && snap.walkPtrIdx == 0

	for snap.walkSlotID < 256 {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		slotOff := int32(snap.walkSlotID) * seg.slotCap
		slotLen := int(seg.slotLens[snap.walkSlotID])
		slot := seg.slotsData[slotOff : slotOff+int32(slotLen) : slotOff+seg.slotCap]

		for snap.walkPtrIdx < len(slot) {
			ptr := &slot[snap.walkPtrIdx]
			snap.walkPtrIdx++
			if skipWithinSlot {
				if ptr.hash16 < snap.hash16 ||
					(ptr.hash16 == snap.hash16 && compareEntryKey(seg, ptr, snap.key) <= 0) {
					continue
				}
			}
			ok := snap.readItem(seg, ptr, now, entry)
			if !ok {
				continue
			}
			// Commit the cursor before releasing the lock: the entry's
			// logical position is durable even if the caller cancels next.
			snap.segID = segID
			snap.slotID = snap.walkSlotID
			snap.hash16 = ptr.hash16
			snap.key = append(snap.key[:0], entry.Key...)
			snap.started = true
			return true, nil
		}
		// Slot exhausted; advance to the next slot.
		snap.walkSlotID++
		snap.walkPtrIdx = 0
		skipWithinSlot = false
	}
	return false, nil
}

// readItem materializes one entry into the reusable scratch buffers and
// writes views of them into entry. Expired entries and keys outside the
// prefix are skipped before the value is read. The returned slices are valid
// only until the next call.
func (snap *PrefixSnapshot) readItem(seg *segment, ptr *entryPtr, now uint32, entry *SnapshotEntry) bool {
	var hdrBuf [ENTRY_HDR_SIZE]byte
	seg.rb.ReadAt(hdrBuf[:], ptr.offset)
	hdr := (*entryHdr)(unsafe.Pointer(&hdrBuf[0]))
	if hdr.expireAt != 0 && hdr.expireAt <= now {
		return false
	}

	keyLen := int(hdr.keyLen)
	if cap(snap.keyBuf) < keyLen {
		snap.keyBuf = make([]byte, keyLen)
	}
	key := snap.keyBuf[:keyLen]
	seg.rb.ReadAt(key, ptr.offset+ENTRY_HDR_SIZE)
	if !bytes.HasPrefix(key, snap.prefix) {
		return false
	}

	valLen := int(hdr.valLen)
	if cap(snap.valBuf) < valLen {
		snap.valBuf = make([]byte, valLen)
	}
	value := snap.valBuf[:valLen]
	seg.rb.ReadAt(value, ptr.offset+ENTRY_HDR_SIZE+int64(keyLen))

	entry.Key = key
	entry.Value = value
	entry.ExpireAt = hdr.expireAt
	return true
}

// compareEntryKey compares the key stored behind ptr with want without
// allocating in the equal-length/equal-content case. The order is (key
// length, key bytes), matching the tie-break used inside a hash16 group.
func compareEntryKey(seg *segment, ptr *entryPtr, want []byte) int {
	if int(ptr.keyLen) != len(want) {
		if int(ptr.keyLen) < len(want) {
			return -1
		}
		return 1
	}
	if seg.rb.EqualAt(want, ptr.offset+ENTRY_HDR_SIZE) {
		return 0
	}
	buf := make([]byte, ptr.keyLen)
	seg.rb.ReadAt(buf, ptr.offset+ENTRY_HDR_SIZE)
	return bytes.Compare(buf, want)
}

// Checkpoint returns a copy of the current resumable position that may be
// retained and serialized while the snapshot continues.
func (snap *PrefixSnapshot) Checkpoint() *SnapshotCheckpoint {
	return &SnapshotCheckpoint{
		Prefix:  append([]byte(nil), snap.prefix...),
		Fence:   snap.fence,
		SegID:   snap.segID,
		SlotID:  snap.slotID,
		Hash16:  snap.hash16,
		Key:     append([]byte(nil), snap.key...),
		Started: snap.started,
		Done:    snap.done,
	}
}

// Close releases scratch resources. A closed snapshot must not be reused;
// its last Checkpoint remains valid for resume.
func (snap *PrefixSnapshot) Close() {
	snap.keyBuf = nil
	snap.valBuf = nil
}

// MarshalBinary encodes the checkpoint into a self-describing, versioned
// byte stream so checkpoints can survive process restarts.
func (cp *SnapshotCheckpoint) MarshalBinary() ([]byte, error) {
	if cp == nil || cp.SegID < 0 || cp.SegID >= segmentCount ||
		cp.SlotID < 0 || cp.SlotID > 255 {
		return nil, ErrCheckpointInvalid
	}
	prefixLen := len(cp.Prefix)
	keyLen := len(cp.Key)
	if prefixLen > 65535 || keyLen > 65535 {
		return nil, ErrCheckpointInvalid
	}
	headerLen := snapshotCheckpointHeaderLen + 8*segmentCount
	total := headerLen + prefixLen + keyLen
	buf := make([]byte, total)
	pos := 0
	binary.BigEndian.PutUint32(buf[pos:], snapshotCheckpointMagic)
	pos += 4
	binary.BigEndian.PutUint16(buf[pos:], snapshotCheckpointVersion)
	pos += 2
	binary.BigEndian.PutUint16(buf[pos:], uint16(prefixLen))
	pos += 2
	binary.BigEndian.PutUint32(buf[pos:], uint32(cp.SegID))
	pos += 4
	binary.BigEndian.PutUint16(buf[pos:], uint16(cp.SlotID))
	pos += 2
	binary.BigEndian.PutUint16(buf[pos:], cp.Hash16)
	pos += 2
	var flags byte
	if cp.Started {
		flags |= 1
	}
	if cp.Done {
		flags |= 2
	}
	buf[pos] = flags
	pos++
	binary.BigEndian.PutUint16(buf[pos:], uint16(keyLen))
	pos += 2
	for i := 0; i < segmentCount; i++ {
		binary.BigEndian.PutUint64(buf[pos:pos+8], cp.Fence[i])
		pos += 8
	}
	copy(buf[pos:], cp.Prefix)
	pos += prefixLen
	copy(buf[pos:], cp.Key)
	return buf, nil
}

// UnmarshalBinary parses a checkpoint produced by MarshalBinary.
func (cp *SnapshotCheckpoint) UnmarshalBinary(data []byte) error {
	minLen := snapshotCheckpointHeaderLen + 8*segmentCount
	if len(data) < minLen {
		return ErrCheckpointInvalid
	}
	pos := 0
	if binary.BigEndian.Uint32(data[pos:]) != snapshotCheckpointMagic {
		return ErrCheckpointInvalid
	}
	pos += 4
	if binary.BigEndian.Uint16(data[pos:]) != snapshotCheckpointVersion {
		return ErrCheckpointInvalid
	}
	pos += 2
	prefixLen := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2
	segID := int(binary.BigEndian.Uint32(data[pos:]))
	pos += 4
	slotID := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2
	hash16 := binary.BigEndian.Uint16(data[pos:])
	pos += 2
	flags := data[pos]
	pos++
	keyLen := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2
	if segID >= segmentCount || slotID > 255 {
		return ErrCheckpointInvalid
	}
	fenceEnd := pos + 8*segmentCount
	if len(data) < fenceEnd+prefixLen+keyLen {
		return ErrCheckpointInvalid
	}
	var fence [segmentCount]uint64
	for i := 0; i < segmentCount; i++ {
		fence[i] = binary.BigEndian.Uint64(data[pos : pos+8])
		pos += 8
	}
	prefix := append([]byte(nil), data[pos:pos+prefixLen]...)
	pos += prefixLen
	key := append([]byte(nil), data[pos:pos+keyLen]...)

	cp.Prefix = prefix
	cp.Fence = fence
	cp.SegID = segID
	cp.SlotID = slotID
	cp.Hash16 = hash16
	cp.Key = key
	cp.Started = flags&1 != 0
	cp.Done = flags&2 != 0
	return nil
}
