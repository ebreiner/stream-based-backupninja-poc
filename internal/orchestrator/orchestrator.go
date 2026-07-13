// Package orchestrator ties the pieces together: fetch the JuiceFS
// metadata snapshot, mount it, create the paired mariadb/files archives for
// one generation, unmount, push the metadata snapshot back, and leave the
// local box holding nothing backup-related when it's done.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/ebreiner/stream-based-backupninja-poc/internal/borgrepo"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/config"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/jfs"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/s3meta"
)

// Run performs one full backup generation.
func Run(ctx context.Context, cfg *config.Config) error {
	if len(cfg.FilesPaths) == 0 {
		return fmt.Errorf("STREAMBORG_FILES_PATHS is required (colon-separated list of paths)")
	}

	crashRecovered, err := recoverStaleState(ctx, cfg.WorkDir)
	if err != nil {
		return fmt.Errorf("recovering state from a previous run: %w", err)
	}
	if crashRecovered {
		// A crash mid `borg create` can leave the local cache believing it
		// saw a repository state that never committed, which trips borg's
		// anti-rollback check on the very next access. Reset our
		// dedicated cache/config now, before anything touches the repo.
		if err := (&borgrepo.Repo{CacheDir: cfg.BorgCacheDir, ConfigDir: cfg.BorgConfigDir}).CrashRecoveryReset(); err != nil {
			return fmt.Errorf("resetting borg cache after crash recovery: %w", err)
		}
	}
	if err := os.MkdirAll(cfg.WorkDir, 0o700); err != nil {
		return fmt.Errorf("create workdir: %w", err)
	}

	store, err := s3meta.New(cfg.S3Endpoint, cfg.S3UseSSL, cfg.S3AccessKey, cfg.S3SecretKey, cfg.MetaBucket, cfg.MetaKey)
	if err != nil {
		return err
	}

	metaLocal := filepath.Join(cfg.WorkDir, "meta.db")
	log.Printf("fetching juicefs metadata snapshot s3://%s/%s", cfg.MetaBucket, cfg.MetaKey)
	if err := store.Fetch(ctx, metaLocal); err != nil {
		return fmt.Errorf("fetch metadata snapshot (has `juicefs format` been run yet? see README): %w", err)
	}

	mnt := &jfs.Mount{
		MetaPath:   metaLocal,
		MountPoint: filepath.Join(cfg.WorkDir, "mnt"),
		CacheDir:   filepath.Join(cfg.WorkDir, "jfscache"),
		LogPath:    filepath.Join(cfg.WorkDir, "mount.log"),
	}
	log.Printf("mounting juicefs volume at %s", mnt.MountPoint)
	if err := mnt.Mount(ctx); err != nil {
		return err
	}

	repo := &borgrepo.Repo{
		Path:       filepath.Join(mnt.MountPoint, cfg.BorgRepoSubpath),
		Passphrase: cfg.BorgPassphrase,
		CacheDir:   cfg.BorgCacheDir,
		ConfigDir:  cfg.BorgConfigDir,
	}

	if err := cleanupOrphans(ctx, repo); err != nil {
		// Non-fatal: log and continue: a leftover orphan doesn't prevent a
		// new, correct generation from being created.
		log.Printf("warning: orphan cleanup failed, continuing anyway: %v", err)
	}

	genID := time.Now().UTC().Format("20060102150405")
	ts := time.Now().UTC().Format("2006-01-02T15:04:05")
	dbArchive := genID + borgrepo.MariaDBSuffix
	filesArchive := genID + borgrepo.FilesSuffix

	log.Printf("streaming mariadb-backup into archive %s", dbArchive)
	mariadbCmd := []string{
		"mariadb-backup", "--backup", "--stream=xbstream",
		"--target-dir=" + filepath.Join(cfg.WorkDir, "xb-target-unused"),
		"-u", cfg.MariaDBUser,
	}
	if cfg.MariaDBHost != "" {
		mariadbCmd = append(mariadbCmd, "--host="+cfg.MariaDBHost)
	}
	if cfg.MariaDBPort != "" {
		mariadbCmd = append(mariadbCmd, "--port="+cfg.MariaDBPort)
	}
	if cfg.MariaDBSocket != "" {
		mariadbCmd = append(mariadbCmd, "--socket="+cfg.MariaDBSocket)
	}
	// Password goes through the environment (MYSQL_PWD), not argv, so it
	// never shows up in `ps`; borg's --content-from-command execs
	// mariadb-backup inheriting its own environment, so this is scoped to
	// just this one call rather than the Repo's general env.
	var mariadbEnv []string
	if cfg.MariaDBPassword != "" {
		mariadbEnv = append(mariadbEnv, "MYSQL_PWD="+cfg.MariaDBPassword)
	}
	if err := repo.CreateFromCommand(ctx, dbArchive, "db.xbstream", ts, mariadbCmd, mariadbEnv); err != nil {
		_ = mnt.Unmount(ctx)
		// No archive was created and the volume wasn't otherwise mutated,
		// so the local metadata copy has nothing the S3 snapshot lacks --
		// safe to discard rather than leave workdir cruft behind.
		_ = os.RemoveAll(cfg.WorkDir)
		return fmt.Errorf("mariadb-backup stream failed, no archive was created: %w", err)
	}

	log.Printf("archiving filesystem paths into archive %s", filesArchive)
	createdWithWarnings, filesErr := repo.CreateFiles(ctx, filesArchive, ts, cfg.FilesPaths)
	switch {
	case filesErr == nil:
		log.Printf("generation %s complete: %s + %s", genID, dbArchive, filesArchive)
	case createdWithWarnings:
		// borg still committed the archive (e.g. one path vanished
		// mid-backup) -- a real, paired generation exists, just with a
		// caveat, so it would be actively wrong to now delete the
		// perfectly good db archive over it. Surface the warning loudly
		// and keep going.
		log.Printf("WARNING: generation %s completed with warnings from borg on %s -- inspect before relying on it: %v", genID, filesArchive, filesErr)
	default:
		log.Printf("files archive failed; deleting now-orphaned db archive %s so it doesn't linger as an invalid generation", dbArchive)
		if delErr := repo.Delete(ctx, dbArchive); delErr != nil {
			log.Printf("ERROR: could not delete orphaned archive %s: %v -- remove it manually with `borg delete %s::%s`", dbArchive, delErr, repo.Path, dbArchive)
		}
		_ = mnt.Unmount(ctx)
		// Net effect on the volume is zero new archives either way (the
		// orphan was just deleted, or deletion failed and got logged for
		// manual follow-up), so there's nothing new the S3 snapshot lacks.
		_ = os.RemoveAll(cfg.WorkDir)
		return fmt.Errorf("files archive failed: %w", filesErr)
	}

	log.Printf("unmounting juicefs volume")
	if err := mnt.Unmount(ctx); err != nil {
		return fmt.Errorf("backup succeeded but unmount failed, metadata snapshot NOT pushed: %w", err)
	}

	historyKey := fmt.Sprintf("juicefs-meta/history/%s.db", genID)
	log.Printf("pushing updated metadata snapshot back to s3://%s/%s (history copy: %s)", cfg.MetaBucket, cfg.MetaKey, historyKey)
	if err := store.Push(ctx, metaLocal, historyKey); err != nil {
		return fmt.Errorf("backup succeeded but pushing the metadata snapshot failed -- retry the push manually before the next run: %w", err)
	}

	if err := os.RemoveAll(cfg.WorkDir); err != nil {
		log.Printf("warning: failed to clean up workdir %s: %v", cfg.WorkDir, err)
	}

	return nil
}

// cleanupOrphans removes any archive whose generation partner is missing --
// the state a hard-killed run between the two `borg create` calls leaves
// behind, which `--content-from-command`'s own atomicity guarantee does not
// cover (it only protects each individual call, not the gap between them).
func cleanupOrphans(ctx context.Context, repo *borgrepo.Repo) error {
	archives, err := repo.ListArchives(ctx)
	if err != nil {
		return err
	}
	orphans := borgrepo.FindOrphans(archives)
	for _, name := range orphans {
		log.Printf("found orphaned archive %s from a previous incomplete run, deleting", name)
		if err := repo.Delete(ctx, name); err != nil {
			return fmt.Errorf("delete orphan %s: %w", name, err)
		}
	}
	return nil
}

// recoverStaleState handles a hard-killed previous process: if the fixed
// workdir still has a live juicefs mount, force-unmount it before touching
// anything else, then wipe the directory so this run starts clean. Reports
// whether a crash was actually found and recovered from, so the caller
// knows whether the borg cache also needs resetting.
func recoverStaleState(ctx context.Context, workDir string) (crashRecovered bool, err error) {
	mountPoint := filepath.Join(workDir, "mnt")
	if _, err := os.Stat(workDir); errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

	mounted, err := jfs.IsMounted(mountPoint)
	if err != nil {
		return false, err
	}
	if mounted {
		log.Printf("found a live juicefs mount at %s left over from a previous run, force-unmounting", mountPoint)
		if err := jfs.ForceUnmount(ctx, mountPoint); err != nil {
			return false, err
		}
		crashRecovered = true
	}
	if err := os.RemoveAll(workDir); err != nil {
		return crashRecovered, err
	}
	return crashRecovered, nil
}
