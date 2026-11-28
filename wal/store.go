package wal

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/integral0909/halyard/raft"
	"github.com/integral0909/halyard/vfs"
)

// Store is the durable storage of one Raft group: a WAL, a snapshot
// directory and the in-memory log that Raft reads from.
type Store struct {
	WAL   *WAL
	Snaps *Snapshotter
	Mem   *raft.MemoryStorage
	// Recovered describes what Open found. Snapshot is the snapshot the
	// state machine must be restored from (empty if none).
	Snapshot  raft.Snapshot
	TornBytes int64
}

// OpenStore opens the storage in dir (subdirectories wal/ and snap/) and
// rebuilds the in-memory log.
func OpenStore(fsys vfs.FS, dir string, opts Options) (*Store, error) {
	snaps, err := NewSnapshotter(fsys, filepath.Join(dir, "snap"))
	if err != nil {
		return nil, err
	}
	snap, err := snaps.Load()
	if err != nil && !errors.Is(err, ErrNoSnapshot) {
		return nil, err
	}
	w, rec, err := Open(fsys, filepath.Join(dir, "wal"), opts)
	if err != nil {
		return nil, err
	}
	mem := raft.NewMemoryStorage()
	if !snap.IsEmpty() {
		if err := mem.ApplySnapshot(snap); err != nil {
			w.Close()
			return nil, err
		}
	}
	var ents []raft.Entry
	for _, e := range rec.Entries {
		if e.Index > snap.Metadata.Index {
			ents = append(ents, e)
		}
	}
	if len(ents) > 0 && ents[0].Index != snap.Metadata.Index+1 {
		w.Close()
		return nil, fmt.Errorf("wal: log starts at %d but snapshot ends at %d", ents[0].Index, snap.Metadata.Index)
	}
	if err := mem.Append(ents); err != nil {
		w.Close()
		return nil, err
	}
	hs := rec.HardState
	// The snapshot file is written before the hard state that follows
	// it. If a crash came in between, bring the hard state up to the
	// snapshot. A durable term below the snapshot's means no vote was
	// ever cast in the snapshot's term, so clearing the vote is safe.
	if hs.Term < snap.Metadata.Term {
		hs.Term = snap.Metadata.Term
		hs.Vote = raft.None
	}
	if hs.Commit < snap.Metadata.Index {
		hs.Commit = snap.Metadata.Index
	}
	last, _ := mem.LastIndex()
	if hs.Commit > last {
		w.Close()
		return nil, fmt.Errorf("wal: commit %d beyond last index %d", hs.Commit, last)
	}
	mem.SetHardState(hs)
	return &Store{WAL: w, Snaps: snaps, Mem: mem, Snapshot: snap, TornBytes: rec.TornBytes}, nil
}

// SaveReady persists the parts of a Ready that must be durable: the
// snapshot first, then entries and hard state.
func (s *Store) SaveReady(rd *raft.Ready) error {
	if !rd.Snapshot.IsEmpty() {
		if err := s.Snaps.Save(rd.Snapshot); err != nil {
			return err
		}
		if err := s.WAL.SaveSnapshot(SnapMarker{Index: rd.Snapshot.Metadata.Index, Term: rd.Snapshot.Metadata.Term}); err != nil {
			return err
		}
		if err := s.Mem.ApplySnapshot(rd.Snapshot); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
			return err
		}
		s.Snapshot = rd.Snapshot
	}
	if err := s.WAL.Save(rd.HardState, rd.Entries, rd.MustSync); err != nil {
		return err
	}
	if err := s.Mem.Append(rd.Entries); err != nil {
		return err
	}
	if !rd.HardState.IsEmpty() {
		s.Mem.SetHardState(rd.HardState)
	}
	return nil
}

// Snapshot records a snapshot of the state machine at index, then trims
// the in-memory log (keeping keep entries for slow followers) and removes
// WAL segments the snapshot covers.
func (s *Store) CreateSnapshot(index uint64, cs raft.ConfState, data []byte, keep uint64) error {
	snap, err := s.Mem.CreateSnapshot(index, &cs, data)
	if err != nil {
		return err
	}
	if err := s.Snaps.Save(snap); err != nil {
		return err
	}
	if err := s.WAL.SaveSnapshot(SnapMarker{Index: index, Term: snap.Metadata.Term}); err != nil {
		return err
	}
	s.Snapshot = snap
	if index > keep {
		if err := s.Mem.Compact(index - keep); err != nil && !errors.Is(err, raft.ErrCompacted) {
			return err
		}
	}
	return s.WAL.ReleaseTo(index)
}

// Bootstrap writes an initial snapshot for a new group, so that every
// replica starts from the same state at the same log position.
func (s *Store) Bootstrap(snap raft.Snapshot) error {
	if err := s.Snaps.Save(snap); err != nil {
		return err
	}
	if err := s.WAL.Save(raft.HardState{Term: snap.Metadata.Term, Commit: snap.Metadata.Index}, nil, true); err != nil {
		return err
	}
	if err := s.WAL.SaveSnapshot(SnapMarker{Index: snap.Metadata.Index, Term: snap.Metadata.Term}); err != nil {
		return err
	}
	if err := s.Mem.ApplySnapshot(snap); err != nil {
		return err
	}
	s.Mem.SetHardState(raft.HardState{Term: snap.Metadata.Term, Commit: snap.Metadata.Index})
	s.Snapshot = snap
	return nil
}

// Close releases the WAL.
func (s *Store) Close() error { return s.WAL.Close() }
