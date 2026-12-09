//go:build linux

package xfs_test

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/nexssp/kernel/xfs"
)

func TestAtomicWritePreserveMode_RespectsUmaskAndExistingMode(t *testing.T) {
	oldUmask := syscall.Umask(0o077)
	defer syscall.Umask(oldUmask)

	dir := t.TempDir()
	newPath := filepath.Join(dir, "new.txt")
	if err := xfs.WriteFileAtomicPreserveMode(newPath, []byte("new"), 0o666); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(newPath)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := info.Mode().Perm(), os.FileMode(0o600); got != want {
		t.Fatalf("new package-level mode = %04o, want umask-masked 0600", got)
	}

	rootDir := filepath.Join(dir, "root")
	if err := os.Mkdir(rootDir, 0o700); err != nil {
		t.Fatal(err)
	}
	r, err := xfs.OpenRoot(rootDir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := r.WriteFileAtomicPreserveMode("new.txt", []byte("new"), 0o666); err != nil {
		t.Fatal(err)
	}
	newInfo, err := r.Stat("new.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := newInfo.Mode().Perm(), os.FileMode(0o600); got != want {
		t.Fatalf("new Root mode = %04o, want umask-masked 0600", got)
	}
	if err := r.WriteFile("existing.txt", []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.Chmod("existing.txt", 0o644); err != nil {
		t.Fatal(err)
	}
	if err := r.WriteFileAtomicPreserveMode("existing.txt", []byte("new"), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err = r.Stat("existing.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := info.Mode().Perm(), os.FileMode(0o644); got != want {
		t.Fatalf("preserved Root mode = %04o, want 0644 despite umask", got)
	}
}

func TestWriteFileAtomic_RespectsUmask(t *testing.T) {
	oldUmask := syscall.Umask(0o027)
	defer syscall.Umask(oldUmask)

	path := filepath.Join(t.TempDir(), "private.txt")
	if err := xfs.WriteFileAtomic(path, []byte("secret"), 0o666); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := info.Mode().Perm(), os.FileMode(0o640); got != want {
		t.Fatalf("mode = %04o, want requested mode masked by umask: %04o", got, want)
	}
}
