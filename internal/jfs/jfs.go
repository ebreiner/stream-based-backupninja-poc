// Package jfs manages the lifecycle of a JuiceFS FUSE mount backed by a
// local SQLite metadata file, so callers can treat "give me a POSIX path
// backed by S3" as a bracketed acquire/release operation.
package jfs

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

type Mount struct {
	MetaPath   string // local path to the sqlite metadata file
	MountPoint string
	CacheDir   string
	LogPath    string
}

// Mount formats a juicefs meta URL from the local sqlite file and mounts it.
// `juicefs mount -d` daemonizes and only returns once the mount is actually
// up, so a non-nil error here means the mount did not happen.
func (m *Mount) Mount(ctx context.Context) error {
	for _, dir := range []string{m.MountPoint, m.CacheDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("jfs: create %s: %w", dir, err)
		}
	}

	// _journal_mode=DELETE keeps the metadata db to a single file instead
	// of WAL mode's main+wal+shm trio. This is a mount-time parameter, not
	// something recorded in the db file itself, so it must be set on every
	// mount identically to how the volume was formatted -- otherwise
	// juicefs silently falls back to its own default (WAL).
	metaURL := "sqlite3://" + m.MetaPath + "?_journal_mode=DELETE"
	cmd := exec.CommandContext(ctx, "juicefs", "mount",
		metaURL, m.MountPoint,
		"-d",
		"--cache-dir", m.CacheDir,
		"--log", m.LogPath,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("jfs: mount failed: %w\n%s", err, out)
	}
	return nil
}

// Unmount tears down the mount, retrying with a lazy/force unmount if the
// clean path fails (e.g. a lingering open file handle).
func (m *Mount) Unmount(ctx context.Context) error {
	mounted, err := IsMounted(m.MountPoint)
	if err != nil {
		return err
	}
	if !mounted {
		return nil
	}

	if out, err := exec.CommandContext(ctx, "juicefs", "umount", m.MountPoint).CombinedOutput(); err != nil {
		// retry with force after a short grace period
		time.Sleep(2 * time.Second)
		if out2, err2 := exec.CommandContext(ctx, "juicefs", "umount", "--force", m.MountPoint).CombinedOutput(); err2 != nil {
			return fmt.Errorf("jfs: umount failed even with --force: %w\nfirst attempt: %s\nsecond attempt: %s", err2, out, out2)
		}
	}

	mounted, err = IsMounted(m.MountPoint)
	if err != nil {
		return err
	}
	if mounted {
		return fmt.Errorf("jfs: %s still mounted after umount", m.MountPoint)
	}
	return nil
}

// IsMounted checks /proc/mounts for an existing juicefs mount at path,
// used both by Unmount and by crash-recovery on startup.
func IsMounted(path string) (bool, error) {
	f, err := os.Open("/proc/mounts")
	if err != nil {
		return false, fmt.Errorf("jfs: read /proc/mounts: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && fields[1] == path {
			return true, nil
		}
	}
	return false, scanner.Err()
}

// ForceUnmount is used during crash recovery, where we don't have a Mount
// struct (fresh process) but know the path from a previous run's workdir.
func ForceUnmount(ctx context.Context, path string) error {
	mounted, err := IsMounted(path)
	if err != nil || !mounted {
		return err
	}
	if out, err := exec.CommandContext(ctx, "juicefs", "umount", "--force", path).CombinedOutput(); err != nil {
		return fmt.Errorf("jfs: force umount %s: %w\n%s", path, err, out)
	}
	return nil
}
