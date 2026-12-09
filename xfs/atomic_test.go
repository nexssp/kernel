package xfs_test

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/nexssp/kernel/xfs"
)

func TestWriteFileAtomicPreserveMode_Contracts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not expose POSIX permission bits")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := xfs.WriteFileAtomicPreserveMode(path, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("preserved replacement permissions = %04o, want 0644", got)
	}

	if err := xfs.WriteFileAtomic(path, []byte("private"), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err = os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("exact-mode replacement permissions = %04o, want 0600", got)
	}
}

func TestWriteFileAtomicPreserveMode_RejectsSymlinkAndDirectory(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.txt")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	if err := xfs.WriteFileAtomicPreserveMode(link, []byte("replacement"), 0o600); err == nil {
		t.Fatal("preserve-mode write accepted a symlink target")
	}
	got, err := os.ReadFile(outside)
	if err != nil || string(got) != "secret" {
		t.Fatalf("symlink target = %q, err=%v; want unchanged secret", got, err)
	}
	if err := os.Mkdir(filepath.Join(dir, "directory"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := xfs.WriteFileAtomicPreserveMode(filepath.Join(dir, "directory"), []byte("replacement"), 0o600); err == nil {
		t.Fatal("preserve-mode write accepted a directory target")
	}
}

func TestWriteFileAtomic_WritesNewContent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	if err := xfs.WriteFileAtomic(path, []byte(`{"version":1}`), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := xfs.WriteFileAtomic(path, []byte(`{"version":2}`), 0o640); err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `{"version":2}` {
		t.Fatalf("content = %q, want latest atomic write", got)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "state.json" {
		t.Fatalf("unexpected directory contents: %v", entries)
	}
}
