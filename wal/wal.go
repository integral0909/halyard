// Package wal implements the write-ahead log and the snapshot files that
// make a Raft group's state durable.
//
// The log is a directory of segment files named by a sequence number.
// Each segment is a series of records:
//
//	+---------+---------+------+---------+
//	| len u32 | crc u32 | type | payload |
//	+---------+---------+------+---------+
//
// len counts the type byte and the payload. crc is the CRC32C of the type
// byte and the payload. Records hold log entries, hard states and snapshot
// markers. A new segment starts with the current hard state and the latest
// snapshot marker, so old segments can be deleted once a snapshot covers
// their entries.
//
// On open, every segment is read. A bad record (short, wrong checksum, or
// garbage length) in the last segment is treated as a torn write: the file
// is truncated at the last good record. A bad record in any other segment
// is reported as corruption, because those segments were synced in full
// before the next one was started.
package wal

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/raft"
	"github.com/integral0909/halyard/vfs"
)

// Record types.
const (
	recEntry     byte = 1
	recHardState byte = 2
	recSnapshot  byte = 3
)

const headerSize = 8

// maxRecordSize bounds a single record; anything larger is garbage.
const maxRecordSize = 256 << 20

// ErrCorrupt is returned when a segment other than the last is damaged.
var ErrCorrupt = errors.New("wal: corrupt segment")

// SyncPolicy controls when the log calls fsync.
type SyncPolicy uint8

const (
	// SyncAlways syncs every write that Raft marks as must-sync. This is
	// the only policy under which Raft's safety argument holds.
	SyncAlways SyncPolicy = iota
	// SyncNever never syncs. It is useful for benchmarks that measure the
	// cost of everything except the disk. A crash can lose acknowledged
	// writes.
	SyncNever
)

// Options configure a WAL.
type Options struct {
	// SegmentSize is the size after which a new segment is started.
	SegmentSize int64
	Sync        SyncPolicy
}

func (o *Options) fill() {
	if o.SegmentSize <= 0 {
		o.SegmentSize = 16 << 20
	}
}

type segment struct {
	seq      uint64
	maxIndex uint64
	size     int64
}

// SnapMarker records that a snapshot at (Index, Term) was saved.
type SnapMarker struct {
	Index, Term uint64
}

// Recovered is what Open read back from the log.
type Recovered struct {
	HardState raft.HardState
	// Entries are the surviving log entries in order. They may begin at
	// any index; entries at or below the snapshot index should be
	// ignored.
	Entries []raft.Entry
	// Snapshot is the newest snapshot marker found.
	Snapshot SnapMarker
	// TornBytes is the number of bytes dropped from the tail of the last
	// segment.
	TornBytes int64
}

// WAL is an append-only log. It is not safe for concurrent use.
type WAL struct {
	fs   vfs.FS
	dir  string
	opts Options

	segs []segment
	cur  vfs.File
	hs   raft.HardState
	snap SnapMarker
	buf  *codec.Writer
	// SyncCount counts fsync calls, for tests and metrics.
	SyncCount int
}

func segmentName(seq uint64) string { return fmt.Sprintf("%016x.wal", seq) }

func parseSegmentName(name string) (uint64, bool) {
	if !strings.HasSuffix(name, ".wal") {
		return 0, false
	}
	seq, err := strconv.ParseUint(strings.TrimSuffix(name, ".wal"), 16, 64)
	return seq, err == nil
}

// Open opens (or creates) the log in dir and returns its content.
func Open(fsys vfs.FS, dir string, opts Options) (*WAL, *Recovered, error) {
	opts.fill()
	if err := fsys.MkdirAll(dir); err != nil {
		return nil, nil, err
	}
	names, err := fsys.List(dir)
	if err != nil {
		return nil, nil, err
	}
	w := &WAL{fs: fsys, dir: dir, opts: opts, buf: codec.NewWriter(4096)}
	rec := &Recovered{}
	var seqs []uint64
	for _, n := range names {
		if seq, ok := parseSegmentName(n); ok {
			seqs = append(seqs, seq)
		}
	}
	for i, seq := range seqs {
		path := filepath.Join(dir, segmentName(seq))
		data, err := fsys.ReadFile(path)
		if err != nil {
			return nil, nil, err
		}
		seg := segment{seq: seq}
		good, err := replay(data, rec, &seg)
		if err != nil {
			if i != len(seqs)-1 {
				return nil, nil, fmt.Errorf("%w: %s at offset %d: %v", ErrCorrupt, path, good, err)
			}
			rec.TornBytes = int64(len(data)) - good
			if err := fsys.Truncate(path, good); err != nil {
				return nil, nil, err
			}
		}
		seg.size = good
		w.segs = append(w.segs, seg)
	}
	w.hs = rec.HardState
	w.snap = rec.Snapshot
	if len(w.segs) == 0 {
		if err := w.createSegment(1); err != nil {
			return nil, nil, err
		}
	} else {
		last := w.segs[len(w.segs)-1]
		f, err := fsys.OpenAppend(filepath.Join(dir, segmentName(last.seq)))
		if err != nil {
			return nil, nil, err
		}
		w.cur = f
	}
	return w, rec, nil
}

// replay decodes records from data into rec. It returns the offset of the
// end of the last good record and an error if a bad record was found.
func replay(data []byte, rec *Recovered, seg *segment) (int64, error) {
	off := 0
	for off < len(data) {
		if len(data)-off < headerSize {
			return int64(off), errors.New("short header")
		}
		r := codec.NewReader(data[off : off+headerSize])
		n := int(r.Uint32())
		crc := r.Uint32()
		if n == 0 || n > maxRecordSize || off+headerSize+n > len(data) {
			return int64(off), errors.New("bad record length")
		}
		body := data[off+headerSize : off+headerSize+n]
		if codec.Checksum(body) != crc {
			return int64(off), errors.New("checksum mismatch")
		}
		if err := apply(body, rec, seg); err != nil {
			return int64(off), err
		}
		off += headerSize + n
	}
	return int64(off), nil
}

func apply(body []byte, rec *Recovered, seg *segment) error {
	r := codec.NewReader(body[1:])
	switch body[0] {
	case recEntry:
		e := raft.DecodeEntry(r)
		if r.Err() != nil {
			return r.Err()
		}
		appendRecovered(rec, e)
		seg.maxIndex = max(seg.maxIndex, e.Index)
	case recHardState:
		hs := raft.DecodeHardState(r)
		if r.Err() != nil {
			return r.Err()
		}
		rec.HardState = hs
	case recSnapshot:
		m := SnapMarker{Index: r.Uvarint(), Term: r.Uvarint()}
		if r.Err() != nil {
			return r.Err()
		}
		if m.Index >= rec.Snapshot.Index {
			rec.Snapshot = m
		}
	default:
		return fmt.Errorf("unknown record type %d", body[0])
	}
	return nil
}

// appendRecovered applies Raft's overwrite rule while replaying: an entry
// at index i replaces the entry at i and everything after it.
func appendRecovered(rec *Recovered, e raft.Entry) {
	ents := rec.Entries
	if len(ents) == 0 {
		rec.Entries = append(ents, e)
		return
	}
	first := ents[0].Index
	last := ents[len(ents)-1].Index
	switch {
	case e.Index == last+1:
		rec.Entries = append(ents, e)
	case e.Index > last+1:
		// A gap: the node installed a snapshot and continued after it.
		rec.Entries = append(ents[:0], e)
	case e.Index <= first:
		rec.Entries = append(ents[:0], e)
	default:
		rec.Entries = append(ents[:e.Index-first], e)
	}
}

func (w *WAL) createSegment(seq uint64) error {
	path := filepath.Join(w.dir, segmentName(seq))
	f, err := w.fs.Create(path)
	if err != nil {
		return err
	}
	// Each segment starts with the current hard state and snapshot
	// marker so that older segments can be removed.
	w.buf.Buf = w.buf.Buf[:0]
	w.encodeHardState(w.hs)
	w.encodeSnap(w.snap)
	if _, err := f.Write(w.buf.Buf); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	// The directory entry must be durable before anything is written to
	// the segment, or a crash could lose a synced segment.
	if err := w.fs.SyncDir(w.dir); err != nil {
		f.Close()
		return err
	}
	w.SyncCount += 2
	w.cur = f
	w.segs = append(w.segs, segment{seq: seq, size: int64(len(w.buf.Buf))})
	return nil
}

func (w *WAL) record(typ byte, payload func()) {
	start := len(w.buf.Buf)
	w.buf.Buf = append(w.buf.Buf, make([]byte, headerSize)...)
	w.buf.Byte(typ)
	payload()
	body := w.buf.Buf[start+headerSize:]
	hdr := codec.Writer{Buf: w.buf.Buf[start:start]}
	hdr.Uint32(uint32(len(body)))
	hdr.Uint32(codec.Checksum(body))
}

func (w *WAL) encodeHardState(hs raft.HardState) {
	w.record(recHardState, func() { raft.EncodeHardState(w.buf, hs) })
}

func (w *WAL) encodeSnap(m SnapMarker) {
	w.record(recSnapshot, func() {
		w.buf.Uvarint(m.Index)
		w.buf.Uvarint(m.Term)
	})
}

// Save appends entries and the hard state. If mustSync is set and the
// policy allows, the write is synced before Save returns.
func (w *WAL) Save(hs raft.HardState, ents []raft.Entry, mustSync bool) error {
	if hs.IsEmpty() && len(ents) == 0 {
		return nil
	}
	w.buf.Buf = w.buf.Buf[:0]
	seg := &w.segs[len(w.segs)-1]
	for i := range ents {
		e := &ents[i]
		w.record(recEntry, func() { raft.EncodeEntry(w.buf, e) })
		seg.maxIndex = max(seg.maxIndex, e.Index)
	}
	if !hs.IsEmpty() {
		w.encodeHardState(hs)
		w.hs = hs
	}
	return w.write(mustSync)
}

// SaveSnapshot records a snapshot marker. The snapshot file itself must be
// saved first.
func (w *WAL) SaveSnapshot(m SnapMarker) error {
	w.buf.Buf = w.buf.Buf[:0]
	w.encodeSnap(m)
	if m.Index > w.snap.Index {
		w.snap = m
	}
	return w.write(true)
}

func (w *WAL) write(mustSync bool) error {
	if _, err := w.cur.Write(w.buf.Buf); err != nil {
		return err
	}
	seg := &w.segs[len(w.segs)-1]
	seg.size += int64(len(w.buf.Buf))
	if mustSync && w.opts.Sync == SyncAlways {
		if err := w.cur.Sync(); err != nil {
			return err
		}
		w.SyncCount++
	}
	if seg.size >= w.opts.SegmentSize {
		return w.cut()
	}
	return nil
}

// cut finishes the current segment and starts a new one.
func (w *WAL) cut() error {
	if w.opts.Sync == SyncAlways {
		if err := w.cur.Sync(); err != nil {
			return err
		}
		w.SyncCount++
	}
	if err := w.cur.Close(); err != nil {
		return err
	}
	return w.createSegment(w.segs[len(w.segs)-1].seq + 1)
}

// ReleaseTo removes old segments whose entries are all at or below index.
// It is called after a snapshot at index is durable. The current segment
// is never removed.
func (w *WAL) ReleaseTo(index uint64) error {
	n := 0
	for n < len(w.segs)-1 && w.segs[n].maxIndex <= index {
		n++
	}
	if n == 0 {
		return nil
	}
	for _, s := range w.segs[:n] {
		if err := w.fs.Remove(filepath.Join(w.dir, segmentName(s.seq))); err != nil {
			return err
		}
	}
	w.segs = append([]segment(nil), w.segs[n:]...)
	return w.fs.SyncDir(w.dir)
}

// Segments returns the number of segment files.
func (w *WAL) Segments() int { return len(w.segs) }

// Sync forces a sync of the current segment.
func (w *WAL) Sync() error {
	w.SyncCount++
	return w.cur.Sync()
}

// Close closes the current segment.
func (w *WAL) Close() error {
	if w.cur == nil {
		return nil
	}
	err := w.cur.Close()
	w.cur = nil
	return err
}
