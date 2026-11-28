package vfs

import (
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// MemFS is an in-memory filesystem that tracks what is durable.
//
// Each file keeps two versions of its content: the bytes written so far
// and the bytes as of the last Sync. The namespace (which names exist) is
// also tracked twice: the live view and the view as of the last SyncDir on
// each directory. Crash throws away everything that was not made durable,
// with options to keep a random prefix of unsynced data and to corrupt the
// tail of what is kept, which models torn writes.
//
// Directories created with MkdirAll and removed with RemoveAll are treated
// as durable right away. This is a simplification.
type MemFS struct {
	mu      sync.Mutex
	files   map[string]*memNode
	durable map[string]*memNode
	dirs    map[string]bool
	// gen is bumped on every crash; handles from an older generation fail.
	gen int
	// Stats.
	Syncs  int
	Writes int
}

type memNode struct {
	data   []byte
	synced []byte
}

// ErrStaleHandle is returned by file handles opened before a crash.
var ErrStaleHandle = errors.New("vfs: file handle is from before a crash")

// NewMemFS returns an empty filesystem.
func NewMemFS() *MemFS {
	return &MemFS{files: map[string]*memNode{}, durable: map[string]*memNode{}, dirs: map[string]bool{"/": true, ".": true}}
}

var _ FS = (*MemFS)(nil)

type memFile struct {
	fs     *MemFS
	name   string
	node   *memNode
	gen    int
	closed bool
}

func (f *memFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.gen != f.fs.gen {
		return 0, ErrStaleHandle
	}
	if f.closed {
		return 0, errors.New("vfs: write to closed file")
	}
	f.node.data = append(f.node.data, p...)
	f.fs.Writes++
	return len(p), nil
}

func (f *memFile) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.gen != f.fs.gen {
		return ErrStaleHandle
	}
	f.node.synced = append(f.node.synced[:0:0], f.node.data...)
	f.fs.Syncs++
	return nil
}

func (f *memFile) Close() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	f.closed = true
	return nil
}

func clean(name string) string { return filepath.Clean(name) }

// Create implements FS.
func (m *MemFS) Create(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = clean(name)
	if !m.dirs[filepath.Dir(name)] {
		return nil, fmt.Errorf("vfs: create %s: %w", name, ErrNotExist)
	}
	n, ok := m.files[name]
	if ok {
		n.data = nil
	} else {
		n = &memNode{}
		m.files[name] = n
	}
	return &memFile{fs: m, name: name, node: n, gen: m.gen}, nil
}

// OpenAppend implements FS.
func (m *MemFS) OpenAppend(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = clean(name)
	n, ok := m.files[name]
	if !ok {
		return nil, fmt.Errorf("vfs: open %s: %w", name, ErrNotExist)
	}
	return &memFile{fs: m, name: name, node: n, gen: m.gen}, nil
}

// ReadFile implements FS.
func (m *MemFS) ReadFile(name string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.files[clean(name)]
	if !ok {
		return nil, fmt.Errorf("vfs: read %s: %w", name, ErrNotExist)
	}
	return append([]byte(nil), n.data...), nil
}

// Truncate implements FS. The truncation is made durable immediately, as
// the OS implementation syncs after truncating.
func (m *MemFS) Truncate(name string, size int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.files[clean(name)]
	if !ok {
		return fmt.Errorf("vfs: truncate %s: %w", name, ErrNotExist)
	}
	if int64(len(n.data)) > size {
		n.data = n.data[:size]
	}
	n.synced = append(n.synced[:0:0], n.data...)
	return nil
}

// Remove implements FS.
func (m *MemFS) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	name = clean(name)
	if _, ok := m.files[name]; !ok {
		return fmt.Errorf("vfs: remove %s: %w", name, ErrNotExist)
	}
	delete(m.files, name)
	return nil
}

// RemoveAll implements FS. It is durable immediately.
func (m *MemFS) RemoveAll(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	dir = clean(dir)
	prefix := dir + "/"
	for _, tbl := range []map[string]*memNode{m.files, m.durable} {
		for name := range tbl {
			if name == dir || strings.HasPrefix(name, prefix) {
				delete(tbl, name)
			}
		}
	}
	for d := range m.dirs {
		if d == dir || strings.HasPrefix(d, prefix) {
			delete(m.dirs, d)
		}
	}
	return nil
}

// Rename implements FS.
func (m *MemFS) Rename(oldname, newname string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	oldname, newname = clean(oldname), clean(newname)
	n, ok := m.files[oldname]
	if !ok {
		return fmt.Errorf("vfs: rename %s: %w", oldname, ErrNotExist)
	}
	delete(m.files, oldname)
	m.files[newname] = n
	return nil
}

// MkdirAll implements FS.
func (m *MemFS) MkdirAll(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	dir = clean(dir)
	for d := dir; ; d = filepath.Dir(d) {
		m.dirs[d] = true
		if d == "/" || d == "." {
			break
		}
	}
	return nil
}

// List implements FS.
func (m *MemFS) List(dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	dir = clean(dir)
	seen := map[string]bool{}
	for name := range m.files {
		if filepath.Dir(name) == dir {
			seen[filepath.Base(name)] = true
		}
	}
	for d := range m.dirs {
		if d != dir && filepath.Dir(d) == dir {
			seen[filepath.Base(d)] = true
		}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out, nil
}

// SyncDir implements FS.
func (m *MemFS) SyncDir(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	dir = clean(dir)
	for name := range m.durable {
		if filepath.Dir(name) == dir {
			if _, ok := m.files[name]; !ok {
				delete(m.durable, name)
			}
		}
	}
	for name, n := range m.files {
		if filepath.Dir(name) == dir {
			m.durable[name] = n
		}
	}
	m.Syncs++
	return nil
}

// CrashOptions control what survives a crash.
type CrashOptions struct {
	// KeepUnsynced, if set, keeps a random prefix of each file's unsynced
	// tail instead of dropping all of it. Real disks may write back some
	// dirty pages before power is lost.
	KeepUnsynced bool
	// TornProb is the chance that the kept unsynced tail of a file ends
	// in garbage bytes.
	TornProb float64
}

// Crash simulates power loss. Only durable names survive, each file keeps
// its synced bytes plus whatever the options allow, and all open handles
// become stale.
func (m *MemFS) Crash(rng *rand.Rand, opts CrashOptions) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gen++
	names := make([]string, 0, len(m.durable))
	for name := range m.durable {
		names = append(names, name)
	}
	// Sorted so that the random choices are the same for a given seed.
	sort.Strings(names)
	files := map[string]*memNode{}
	durable := map[string]*memNode{}
	for _, name := range names {
		old := m.durable[name]
		data := append([]byte(nil), old.synced...)
		if opts.KeepUnsynced && rng != nil && len(old.data) > len(old.synced) && string(old.data[:len(old.synced)]) == string(old.synced) {
			tail := old.data[len(old.synced):]
			k := rng.Intn(len(tail) + 1)
			kept := append([]byte(nil), tail[:k]...)
			if k > 0 && rng.Float64() < opts.TornProb {
				// Overwrite up to 8 bytes at the end with garbage.
				g := 1 + rng.Intn(min(8, k))
				for i := k - g; i < k; i++ {
					kept[i] = byte(rng.Intn(256))
				}
			}
			data = append(data, kept...)
		}
		n := &memNode{data: data, synced: append([]byte(nil), data...)}
		files[name] = n
		durable[name] = n
	}
	m.files = files
	m.durable = durable
}

// Size returns the current length of a file, or -1 if it does not exist.
func (m *MemFS) Size(name string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.files[clean(name)]
	if !ok {
		return -1
	}
	return len(n.data)
}

// Corrupt flips one byte at offset in a file (for tests).
func (m *MemFS) Corrupt(name string, offset int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.files[clean(name)]
	if !ok || offset >= len(n.data) {
		return
	}
	n.data[offset] ^= 0xff
	if offset < len(n.synced) {
		n.synced[offset] ^= 0xff
	}
}
