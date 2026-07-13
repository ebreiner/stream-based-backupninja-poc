// Command streamborg is a thin orchestrator around mariadb-backup, juicefs
// and borg: it streams a physical MariaDB backup straight into a Borg
// archive (no local xtrabackup target directory), archives the rest of the
// filesystem into a second, paired archive, and stores the Borg repository
// on S3 via an ephemeral JuiceFS mount that leaves no state behind when a
// run finishes cleanly.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/ebreiner/stream-based-backupninja-poc/internal/config"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/jfs"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/orchestrator"
	"github.com/ebreiner/stream-based-backupninja-poc/internal/s3meta"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("streamborg ")

	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	cfg, err := config.FromEnv()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	ctx := context.Background()

	switch os.Args[1] {
	case "bootstrap":
		if err := orchestrator.Bootstrap(ctx, cfg); err != nil {
			log.Fatalf("bootstrap failed: %v", err)
		}
	case "run":
		if err := orchestrator.Run(ctx, cfg); err != nil {
			log.Fatalf("run failed: %v", err)
		}
	case "mount":
		if err := doMount(ctx, cfg); err != nil {
			log.Fatalf("mount failed: %v", err)
		}
	case "umount":
		if err := doUmount(ctx, cfg); err != nil {
			log.Fatalf("umount failed: %v", err)
		}
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `streamborg <command>

Commands:
  bootstrap  One-time setup: juicefs format (creates its data bucket),
             borg init, push the initial metadata snapshot to S3. Run
             this exactly once per repo; refuses to run again once a
             snapshot exists.
  run     Fetch metadata, mount, create one backup generation (paired
          "<gen>_mariadb" + "<gen>_files" archives), unmount, push
          metadata back. This is what cron/systemd should call.
  mount   Fetch metadata and mount the JuiceFS volume for manual
          inspection/restore (borg list, borg extract, ...). Prints the
          mount point. Leaves the mount up until "umount" is run.
  umount  Unmount a volume brought up with "mount" and push the metadata
          snapshot back.

See README.md for required environment variables.`)
}

func doMount(ctx context.Context, cfg *config.Config) error {
	store, err := s3meta.New(cfg.S3Endpoint, cfg.S3UseSSL, cfg.S3AccessKey, cfg.S3SecretKey, cfg.MetaBucket, cfg.MetaKey)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(cfg.WorkDir, 0o700); err != nil {
		return err
	}
	metaLocal := filepath.Join(cfg.WorkDir, "meta.db")
	if err := store.Fetch(ctx, metaLocal); err != nil {
		return err
	}

	mnt := &jfs.Mount{
		MetaPath:   metaLocal,
		MountPoint: filepath.Join(cfg.WorkDir, "mnt"),
		CacheDir:   filepath.Join(cfg.WorkDir, "jfscache"),
		LogPath:    filepath.Join(cfg.WorkDir, "mount.log"),
	}
	if err := mnt.Mount(ctx); err != nil {
		return err
	}

	repoPath := filepath.Join(mnt.MountPoint, cfg.BorgRepoSubpath)
	fmt.Printf("mounted at: %s\nborg repo:  %s\n\nexport BORG_PASSPHRASE=%q\nexport BORG_RELOCATED_REPO_ACCESS_IS_OK=yes\nexport BORG_CACHE_DIR=%q\nexport BORG_CONFIG_DIR=%q\nborg list %s\n\nWhen done: streamborg umount\n",
		mnt.MountPoint, repoPath, cfg.BorgPassphrase, cfg.BorgCacheDir, cfg.BorgConfigDir, repoPath)
	return nil
}

func doUmount(ctx context.Context, cfg *config.Config) error {
	mnt := &jfs.Mount{
		MountPoint: filepath.Join(cfg.WorkDir, "mnt"),
	}
	if err := mnt.Unmount(ctx); err != nil {
		return err
	}

	store, err := s3meta.New(cfg.S3Endpoint, cfg.S3UseSSL, cfg.S3AccessKey, cfg.S3SecretKey, cfg.MetaBucket, cfg.MetaKey)
	if err != nil {
		return err
	}
	metaLocal := filepath.Join(cfg.WorkDir, "meta.db")
	if err := store.Push(ctx, metaLocal, ""); err != nil {
		return err
	}
	return os.RemoveAll(cfg.WorkDir)
}
