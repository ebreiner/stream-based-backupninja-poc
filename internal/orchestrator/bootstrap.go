package orchestrator

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/ebreiner/stream-based-backupninja-poc/internal/borgrepo"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/config"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/jfs"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/s3meta"
)

// Bootstrap performs the one-time setup `run` depends on: format a fresh
// JuiceFS volume (this also creates its data bucket), borg-init a repo on
// it, and push the resulting metadata snapshot to S3 as the canonical
// starting point. This is provisioning, not something `run` should ever
// do implicitly -- it refuses to proceed if a snapshot already exists at
// the configured location, so it can't accidentally clobber a live setup.
func Bootstrap(ctx context.Context, cfg *config.Config) error {
	store, err := s3meta.New(cfg.S3Endpoint, cfg.S3UseSSL, cfg.S3AccessKey, cfg.S3SecretKey, cfg.MetaBucket, cfg.MetaKey)
	if err != nil {
		return err
	}

	probePath := filepath.Join(os.TempDir(), "streamborg-bootstrap-probe.db")
	defer os.Remove(probePath)
	if err := store.Fetch(ctx, probePath); err == nil {
		return fmt.Errorf("a metadata snapshot already exists at s3://%s/%s -- refusing to re-bootstrap over a live setup (delete it first if you really mean to start over)", cfg.MetaBucket, cfg.MetaKey)
	} else if err != s3meta.ErrNoSnapshot {
		return fmt.Errorf("checking for an existing snapshot: %w", err)
	}

	if err := os.RemoveAll(cfg.WorkDir); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.WorkDir, 0o700); err != nil {
		return err
	}

	scheme := "http"
	if cfg.S3UseSSL {
		scheme = "https"
	}
	bucketURL := fmt.Sprintf("%s://%s/%s", scheme, cfg.S3Endpoint, cfg.JuicefsDataBucket)
	metaLocal := filepath.Join(cfg.WorkDir, "meta.db")

	log.Printf("formatting juicefs volume %q (data bucket: %s)", cfg.JuicefsVolumeName, bucketURL)
	formatCmd := exec.CommandContext(ctx, "juicefs", "format",
		"--storage", "minio",
		"--bucket", bucketURL,
		"--access-key", cfg.S3AccessKey,
		"--secret-key", cfg.S3SecretKey,
		"sqlite3://"+metaLocal+"?_journal_mode=DELETE",
		cfg.JuicefsVolumeName,
	)
	if out, err := formatCmd.CombinedOutput(); err != nil {
		return fmt.Errorf("juicefs format: %w\n%s", err, out)
	}

	mnt := &jfs.Mount{
		MetaPath:   metaLocal,
		MountPoint: filepath.Join(cfg.WorkDir, "mnt"),
		CacheDir:   filepath.Join(cfg.WorkDir, "jfscache"),
		LogPath:    filepath.Join(cfg.WorkDir, "mount.log"),
	}
	log.Printf("mounting %s to initialize the borg repo", mnt.MountPoint)
	if err := mnt.Mount(ctx); err != nil {
		return err
	}

	repoPath := filepath.Join(mnt.MountPoint, cfg.BorgRepoSubpath)
	if err := os.MkdirAll(repoPath, 0o700); err != nil {
		_ = mnt.Unmount(ctx)
		return err
	}

	repo := &borgrepo.Repo{
		Path:       repoPath,
		Passphrase: cfg.BorgPassphrase,
		CacheDir:   cfg.BorgCacheDir,
		ConfigDir:  cfg.BorgConfigDir,
	}
	log.Printf("initializing borg repo at %s", repoPath)
	if err := repo.Init(ctx); err != nil {
		_ = mnt.Unmount(ctx)
		return err
	}

	if err := mnt.Unmount(ctx); err != nil {
		return fmt.Errorf("borg repo was initialized but unmount failed, metadata snapshot NOT pushed -- do not run `run` yet: %w", err)
	}

	log.Printf("pushing initial metadata snapshot to s3://%s/%s", cfg.MetaBucket, cfg.MetaKey)
	if err := store.Push(ctx, metaLocal, ""); err != nil {
		return fmt.Errorf("borg repo was initialized but pushing the metadata snapshot failed -- retry the push before running `run`: %w", err)
	}

	if err := os.RemoveAll(cfg.WorkDir); err != nil {
		log.Printf("warning: failed to clean up workdir %s: %v", cfg.WorkDir, err)
	}

	log.Printf("bootstrap complete: volume %q, repo subpath %q", cfg.JuicefsVolumeName, cfg.BorgRepoSubpath)
	return nil
}
