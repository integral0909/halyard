package wal

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/raft"
	"github.com/integral0909/halyard/vfs"
)

// ErrNoSnapshot is returned by Load when no valid snapshot file exists.
var ErrNoSnapshot = errors.New("wal: no snapshot")

// Snapshotter stores snapshot files in a directory. Files are named
// <term>-<index>.snap and hold a CRC32C, a length and the encoded
// snapshot. They are written to a temporary name, synced and renamed, so a
// crash leaves either the old file set or the new one.
type Snapshotter struct {
	fs  vfs.FS
	dir string
	// Keep is the number of snapshot files kept after a save.
	Keep int
}

// NewSnapshotter returns a Snapshotter for dir, creating it if needed.
func NewSnapshotter(fsys vfs.FS, dir string) (*Snapshotter, error) {
	if err := fsys.MkdirAll(dir); err != nil {
		return nil, err
	}
	return &Snapshotter{fs: fsys, dir: dir, Keep: 2}, nil
}

func snapName(term, index uint64) string { return fmt.Sprintf("%016x-%016x.snap", term, index) }

func parseSnapName(name string) (term, index uint64, ok bool) {
	if !strings.HasSuffix(name, ".snap") {
		return 0, 0, false
	}
	parts := strings.Split(strings.TrimSuffix(name, ".snap"), "-")
	if len(parts) != 2 {
		return 0, 0, false
	}
	t, err1 := strconv.ParseUint(parts[0], 16, 64)
	i, err2 := strconv.ParseUint(parts[1], 16, 64)
	return t, i, err1 == nil && err2 == nil
}

// Save writes a snapshot file atomically and removes older files beyond
// Keep.
func (s *Snapshotter) Save(snap raft.Snapshot) error {
	body := codec.NewWriter(len(snap.Data) + 64)
	raft.EncodeSnapshot(body, &snap)
	out := codec.NewWriter(len(body.Buf) + 12)
	out.Uint32(codec.Checksum(body.Buf))
	out.Uint64(uint64(len(body.Buf)))
	out.Buf = append(out.Buf, body.Buf...)
	name := filepath.Join(s.dir, snapName(snap.Metadata.Term, snap.Metadata.Index))
	if err := vfs.WriteFileAtomic(s.fs, name, out.Buf); err != nil {
		return err
	}
	return s.purge()
}

type snapFile struct {
	name        string
	term, index uint64
}

func (s *Snapshotter) list() ([]snapFile, error) {
	names, err := s.fs.List(s.dir)
	if err != nil {
		return nil, err
	}
	var files []snapFile
	for _, n := range names {
		if t, i, ok := parseSnapName(n); ok {
			files = append(files, snapFile{name: n, term: t, index: i})
		}
	}
	sort.Slice(files, func(a, b int) bool { return files[a].index > files[b].index })
	return files, nil
}

func (s *Snapshotter) purge() error {
	files, err := s.list()
	if err != nil {
		return err
	}
	keep := max(s.Keep, 1)
	removed := false
	for i, f := range files {
		if i >= keep {
			if err := s.fs.Remove(filepath.Join(s.dir, f.name)); err != nil {
				return err
			}
			removed = true
		}
	}
	names, _ := s.fs.List(s.dir)
	for _, n := range names {
		if strings.HasSuffix(n, ".tmp") {
			_ = s.fs.Remove(filepath.Join(s.dir, n))
			removed = true
		}
	}
	if removed {
		return s.fs.SyncDir(s.dir)
	}
	return nil
}

// Load returns the newest snapshot that passes its checksum.
func (s *Snapshotter) Load() (raft.Snapshot, error) {
	files, err := s.list()
	if err != nil {
		return raft.Snapshot{}, err
	}
	for _, f := range files {
		snap, err := s.read(filepath.Join(s.dir, f.name))
		if err == nil {
			return snap, nil
		}
	}
	return raft.Snapshot{}, ErrNoSnapshot
}

func (s *Snapshotter) read(path string) (raft.Snapshot, error) {
	data, err := s.fs.ReadFile(path)
	if err != nil {
		return raft.Snapshot{}, err
	}
	r := codec.NewReader(data)
	crc := r.Uint32()
	n := r.Uint64()
	if r.Err() != nil || n != uint64(r.Len()) {
		return raft.Snapshot{}, errors.New("wal: snapshot file truncated")
	}
	body := data[12:]
	if codec.Checksum(body) != crc {
		return raft.Snapshot{}, errors.New("wal: snapshot checksum mismatch")
	}
	br := codec.NewReader(body)
	snap := raft.DecodeSnapshot(br)
	if br.Err() != nil {
		return raft.Snapshot{}, br.Err()
	}
	return snap, nil
}
