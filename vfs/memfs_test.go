package vfs

import (
	"math/rand"
	"testing"
)

func TestMemFSCrashSemantics(t *testing.T) {
	m := NewMemFS()
	_ = m.MkdirAll("/d")
	f, err := m.Create("/d/a")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte("hello"))
	_ = f.Sync()
	// The name was never made durable with SyncDir.
	m.Crash(nil, CrashOptions{})
	if Exists(m, "/d/a") {
		t.Fatalf("file without a durable directory entry survived a crash")
	}

	f, _ = m.Create("/d/b")
	_ = m.SyncDir("/d")
	_, _ = f.Write([]byte("synced"))
	_ = f.Sync()
	_, _ = f.Write([]byte("-lost"))
	m.Crash(nil, CrashOptions{})
	data, err := m.ReadFile("/d/b")
	if err != nil || string(data) != "synced" {
		t.Fatalf("data = %q, %v", data, err)
	}
	if _, err := f.Write([]byte("x")); err != ErrStaleHandle {
		t.Fatalf("stale handle write err = %v", err)
	}
}

func TestMemFSKeepUnsyncedPrefix(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		m := NewMemFS()
		_ = m.MkdirAll("/d")
		f, _ := m.Create("/d/a")
		_ = m.SyncDir("/d")
		_, _ = f.Write([]byte("base"))
		_ = f.Sync()
		_, _ = f.Write([]byte("0123456789"))
		m.Crash(rand.New(rand.NewSource(seed)), CrashOptions{KeepUnsynced: true})
		data, _ := m.ReadFile("/d/a")
		want := "base0123456789"
		if len(data) < 4 || string(data) != want[:len(data)] {
			t.Fatalf("seed %d: data %q is not a prefix of %q", seed, data, want)
		}
	}
}

func TestMemFSRenameNeedsDirSync(t *testing.T) {
	m := NewMemFS()
	_ = m.MkdirAll("/d")
	if err := WriteFileAtomic(m, "/d/x", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	f, _ := m.Create("/d/x.tmp")
	_, _ = f.Write([]byte("v2"))
	_ = f.Sync()
	_ = m.Rename("/d/x.tmp", "/d/x")
	m.Crash(nil, CrashOptions{})
	data, _ := m.ReadFile("/d/x")
	if string(data) != "v1" {
		t.Fatalf("rename without dir sync survived: %q", data)
	}
	names, _ := m.List("/")
	if len(names) != 1 || names[0] != "d" {
		t.Fatalf("list / = %v", names)
	}
}
