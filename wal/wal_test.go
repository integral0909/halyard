package wal

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/integral0909/halyard/raft"
	"github.com/integral0909/halyard/vfs"
)

func ents(lo, hi, term uint64) []raft.Entry {
	var out []raft.Entry
	for i := lo; i <= hi; i++ {
		out = append(out, raft.Entry{Index: i, Term: term, Data: []byte(fmt.Sprintf("e%d-t%d", i, term))})
	}
	return out
}

func checkEntries(t *testing.T, got, want []raft.Entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i].Index != want[i].Index || got[i].Term != want[i].Term || string(got[i].Data) != string(want[i].Data) {
			t.Fatalf("entry %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestWALReopen(t *testing.T) {
	fs := vfs.NewMemFS()
	w, rec, err := Open(fs, "/w", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Entries) != 0 || !rec.HardState.IsEmpty() {
		t.Fatalf("fresh log not empty: %+v", rec)
	}
	hs := raft.HardState{Term: 2, Vote: 1, Commit: 3}
	if err := w.Save(hs, ents(1, 5, 2), true); err != nil {
		t.Fatal(err)
	}
	w.Close()
	_, rec, err = Open(fs, "/w", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if rec.HardState != hs {
		t.Fatalf("hard state %+v, want %+v", rec.HardState, hs)
	}
	checkEntries(t, rec.Entries, ents(1, 5, 2))
}

func TestWALOverwrite(t *testing.T) {
	fs := vfs.NewMemFS()
	w, _, _ := Open(fs, "/w", Options{})
	_ = w.Save(raft.HardState{Term: 1}, ents(1, 6, 1), true)
	// A new leader replaced entries from index 4.
	_ = w.Save(raft.HardState{Term: 2}, ents(4, 5, 2), true)
	w.Close()
	_, rec, err := Open(fs, "/w", Options{})
	if err != nil {
		t.Fatal(err)
	}
	want := append(ents(1, 3, 1), ents(4, 5, 2)...)
	checkEntries(t, rec.Entries, want)
}

func TestWALSegmentsAndRelease(t *testing.T) {
	fs := vfs.NewMemFS()
	w, _, _ := Open(fs, "/w", Options{SegmentSize: 256})
	for i := uint64(1); i <= 100; i++ {
		if err := w.Save(raft.HardState{Term: 1, Commit: i}, ents(i, i, 1), true); err != nil {
			t.Fatal(err)
		}
	}
	if w.Segments() < 5 {
		t.Fatalf("segments = %d, want several", w.Segments())
	}
	before := w.Segments()
	if err := w.SaveSnapshot(SnapMarker{Index: 60, Term: 1}); err != nil {
		t.Fatal(err)
	}
	if err := w.ReleaseTo(60); err != nil {
		t.Fatal(err)
	}
	if w.Segments() >= before {
		t.Fatalf("release removed nothing (%d segments)", w.Segments())
	}
	w.Close()
	_, rec, err := Open(fs, "/w", Options{SegmentSize: 256})
	if err != nil {
		t.Fatal(err)
	}
	if rec.HardState.Commit != 100 {
		t.Fatalf("commit = %d, want 100", rec.HardState.Commit)
	}
	if rec.Snapshot.Index != 60 {
		t.Fatalf("snapshot marker = %+v", rec.Snapshot)
	}
	last := rec.Entries[len(rec.Entries)-1]
	if last.Index != 100 || rec.Entries[0].Index > 61 {
		t.Fatalf("entries [%d, %d], want to cover (60, 100]", rec.Entries[0].Index, last.Index)
	}
}

func TestWALLosesUnsyncedOnCrash(t *testing.T) {
	fs := vfs.NewMemFS()
	w, _, _ := Open(fs, "/w", Options{})
	_ = w.Save(raft.HardState{Term: 1, Commit: 2}, ents(1, 3, 1), true)
	_ = w.Save(raft.HardState{}, ents(4, 6, 1), false) // not synced
	fs.Crash(rand.New(rand.NewSource(1)), vfs.CrashOptions{})
	_, rec, err := Open(fs, "/w", Options{})
	if err != nil {
		t.Fatal(err)
	}
	checkEntries(t, rec.Entries, ents(1, 3, 1))
}

func TestWALTornWriteRecovery(t *testing.T) {
	for seed := int64(0); seed < 50; seed++ {
		fs := vfs.NewMemFS()
		w, _, _ := Open(fs, "/w", Options{})
		_ = w.Save(raft.HardState{Term: 1, Commit: 1}, ents(1, 3, 1), true)
		_ = w.Save(raft.HardState{Term: 1, Commit: 3}, ents(4, 20, 1), false)
		fs.Crash(rand.New(rand.NewSource(seed)), vfs.CrashOptions{KeepUnsynced: true, TornProb: 1})
		w2, rec, err := Open(fs, "/w", Options{})
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		// Synced entries survive; anything kept after them is an intact
		// prefix of what was written.
		if len(rec.Entries) < 3 {
			t.Fatalf("seed %d: lost synced entries", seed)
		}
		checkEntries(t, rec.Entries, ents(1, uint64(len(rec.Entries)), 1))
		// The log must be appendable after repair.
		next := uint64(len(rec.Entries)) + 1
		if err := w2.Save(raft.HardState{Term: 2}, ents(next, next, 2), true); err != nil {
			t.Fatal(err)
		}
		w2.Close()
		_, rec2, err := Open(fs, "/w", Options{})
		if err != nil {
			t.Fatalf("seed %d reopen: %v", seed, err)
		}
		if rec2.TornBytes != 0 || rec2.Entries[len(rec2.Entries)-1].Index != next {
			t.Fatalf("seed %d: repaired log not clean: torn=%d", seed, rec2.TornBytes)
		}
	}
}

func TestWALCorruptOldSegment(t *testing.T) {
	fs := vfs.NewMemFS()
	w, _, _ := Open(fs, "/w", Options{SegmentSize: 128})
	for i := uint64(1); i <= 30; i++ {
		_ = w.Save(raft.HardState{Term: 1}, ents(i, i, 1), true)
	}
	w.Close()
	fs.Corrupt("/w/"+segmentName(1), 40)
	_, _, err := Open(fs, "/w", Options{SegmentSize: 128})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestWALRandomCrashes(t *testing.T) {
	// Repeatedly write, sync sometimes, crash, recover. After every
	// recovery the log must contain everything that was synced and be
	// consistent with what was written.
	rng := rand.New(rand.NewSource(42))
	fs := vfs.NewMemFS()
	opts := Options{SegmentSize: 512}
	var written []raft.Entry // the model: entries as last written
	synced := 0              // len(written) as of the last sync
	for round := 0; round < 200; round++ {
		w, rec, err := Open(fs, "/w", opts)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if len(rec.Entries) < synced {
			t.Fatalf("round %d: recovered %d entries, %d were synced", round, len(rec.Entries), synced)
		}
		checkEntries(t, rec.Entries, written[:len(rec.Entries)])
		written = written[:len(rec.Entries)]
		synced = len(written)
		term := uint64(round + 1)
		for op := 0; op < 1+rng.Intn(5); op++ {
			lo := uint64(len(written)) + 1
			if lo > 2 && rng.Intn(4) == 0 {
				lo -= uint64(rng.Intn(2) + 1) // overwrite a suffix
			}
			batch := ents(lo, lo+uint64(rng.Intn(4)), term)
			sync := rng.Intn(2) == 0
			if err := w.Save(raft.HardState{Term: term}, batch, sync); err != nil {
				t.Fatal(err)
			}
			written = append(written[:lo-1], batch...)
			if sync {
				synced = len(written)
			} else if synced > int(lo-1) {
				// The overwritten synced suffix may come back after a
				// crash; only the untouched prefix is guaranteed.
				synced = int(lo - 1)
			}
		}
		fs.Crash(rng, vfs.CrashOptions{KeepUnsynced: rng.Intn(2) == 0, TornProb: 0.5})
		// After a crash the recovered log may hold old entries that a
		// lost overwrite would have replaced. Recompute the model from
		// what survives.
		_, rec, err = Open(fs, "/w", opts)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if len(rec.Entries) < synced {
			t.Fatalf("round %d: recovered %d entries, %d were synced", round, len(rec.Entries), synced)
		}
		checkEntries(t, rec.Entries[:synced], written[:synced])
		written = append([]raft.Entry(nil), rec.Entries...)
		synced = len(written)
	}
}

func TestWALOnRealFS(t *testing.T) {
	dir := t.TempDir()
	fs := vfs.OS{}
	w, _, err := Open(fs, dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	_ = w.Save(raft.HardState{Term: 3, Vote: 2, Commit: 4}, ents(1, 4, 3), true)
	w.Close()
	// Append garbage to simulate a torn write.
	f, err := os.OpenFile(filepath.Join(dir, segmentName(1)), os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0x20, 0, 0, 0, 1, 2, 3})
	f.Close()
	_, rec, err := Open(fs, dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if rec.TornBytes != 7 {
		t.Fatalf("torn bytes = %d, want 7", rec.TornBytes)
	}
	checkEntries(t, rec.Entries, ents(1, 4, 3))
}

func TestSnapshotterAtomicAndFallback(t *testing.T) {
	fs := vfs.NewMemFS()
	s, err := NewSnapshotter(fs, "/s")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("err = %v, want ErrNoSnapshot", err)
	}
	mk := func(i uint64) raft.Snapshot {
		return raft.Snapshot{Metadata: raft.SnapshotMetadata{Index: i, Term: 1, ConfState: raft.ConfState{Voters: []uint64{1, 2, 3}}}, Data: []byte(fmt.Sprintf("data%d", i))}
	}
	for _, i := range []uint64{10, 20, 30} {
		if err := s.Save(mk(i)); err != nil {
			t.Fatal(err)
		}
	}
	names, _ := fs.List("/s")
	if len(names) != 2 {
		t.Fatalf("kept %v, want 2 files", names)
	}
	got, err := s.Load()
	if err != nil || got.Metadata.Index != 30 || string(got.Data) != "data30" {
		t.Fatalf("load = %+v, %v", got, err)
	}
	// Corrupt the newest: Load falls back to the older one.
	fs.Corrupt("/s/"+snapName(1, 30), 20)
	got, err = s.Load()
	if err != nil || got.Metadata.Index != 20 {
		t.Fatalf("fallback load = %+v, %v", got.Metadata, err)
	}
	// A crash in the middle of a save leaves the old files readable.
	f, _ := fs.Create("/s/" + snapName(1, 40) + ".tmp")
	_, _ = f.Write([]byte("partial"))
	fs.Crash(nil, vfs.CrashOptions{})
	got, err = s.Load()
	if err != nil || got.Metadata.Index != 20 {
		t.Fatalf("after crash load = %+v, %v", got.Metadata, err)
	}
}

func TestStoreSnapshotCompactionAndRecovery(t *testing.T) {
	fs := vfs.NewMemFS()
	opts := Options{SegmentSize: 300}
	st, err := OpenStore(fs, "/g", opts)
	if err != nil {
		t.Fatal(err)
	}
	boot := raft.Snapshot{Metadata: raft.SnapshotMetadata{Index: 1, Term: 1, ConfState: raft.ConfState{Voters: []uint64{1}}}, Data: []byte("boot")}
	if err := st.Bootstrap(boot); err != nil {
		t.Fatal(err)
	}
	for i := uint64(2); i <= 50; i++ {
		rd := raft.Ready{HardState: raft.HardState{Term: 2, Vote: 1, Commit: i}, Entries: ents(i, i, 2), MustSync: true}
		if err := st.SaveReady(&rd); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.CreateSnapshot(40, raft.ConfState{Voters: []uint64{1}}, []byte("state40"), 5); err != nil {
		t.Fatal(err)
	}
	if fi, _ := st.Mem.FirstIndex(); fi != 36 {
		t.Fatalf("first index after compaction = %d, want 36", fi)
	}
	st.Close()
	fs.Crash(nil, vfs.CrashOptions{})
	st2, err := OpenStore(fs, "/g", opts)
	if err != nil {
		t.Fatal(err)
	}
	if st2.Snapshot.Metadata.Index != 40 || string(st2.Snapshot.Data) != "state40" {
		t.Fatalf("recovered snapshot %+v", st2.Snapshot.Metadata)
	}
	if fi, _ := st2.Mem.FirstIndex(); fi != 41 {
		t.Fatalf("first = %d, want 41", fi)
	}
	if li, _ := st2.Mem.LastIndex(); li != 50 {
		t.Fatalf("last = %d, want 50", li)
	}
	hs, _, _ := st2.Mem.InitialState()
	if hs.Commit != 50 || hs.Term != 2 || hs.Vote != 1 {
		t.Fatalf("hard state %+v", hs)
	}
}

func TestStoreClampsHardStateToSnapshot(t *testing.T) {
	fs := vfs.NewMemFS()
	st, _ := OpenStore(fs, "/g", Options{})
	rd := raft.Ready{HardState: raft.HardState{Term: 1, Commit: 0}, Entries: ents(1, 2, 1), MustSync: true}
	_ = st.SaveReady(&rd)
	// A snapshot from a leader at term 5 is saved, then the crash hits
	// before the matching hard state is written.
	snap := raft.Snapshot{Metadata: raft.SnapshotMetadata{Index: 10, Term: 5, ConfState: raft.ConfState{Voters: []uint64{1, 2}}}}
	_ = st.Snaps.Save(snap)
	fs.Crash(nil, vfs.CrashOptions{})
	st2, err := OpenStore(fs, "/g", Options{})
	if err != nil {
		t.Fatal(err)
	}
	hs, _, _ := st2.Mem.InitialState()
	if hs.Commit != 10 || hs.Term != 5 || hs.Vote != 0 {
		t.Fatalf("hard state %+v, want commit 10 term 5", hs)
	}
}
