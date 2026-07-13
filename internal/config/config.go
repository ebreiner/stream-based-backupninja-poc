// Package config loads streamborg's configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Config holds everything streamborg needs to run one backup generation.
type Config struct {
	// S3-compatible endpoint that stores both the JuiceFS data blocks
	// (managed by juicefs itself, configured at `juicefs format` time) and
	// the JuiceFS SQLite metadata snapshot (managed by streamborg).
	S3Endpoint  string
	S3UseSSL    bool
	S3AccessKey string
	S3SecretKey string

	// Bucket/key-prefix where the canonical JuiceFS SQLite metadata file
	// (and any WAL/journal sidecars) live as plain objects, independent of
	// the JuiceFS volume they describe, since they must be fetchable
	// before anything can be mounted. Objects are named "<prefix>",
	// "<prefix>-wal", "<prefix>-journal", etc.
	MetaBucket string
	MetaKey    string

	// Fixed local working directory. Used (and removed again) for the
	// lifetime of a single mount; a fixed path lets a restarted process
	// detect and clean up state left by a crashed prior run.
	WorkDir string

	// Path *inside* the JuiceFS mount where the Borg repository lives.
	BorgRepoSubpath string
	BorgPassphrase  string

	// Dedicated, persistent (across runs) cache/config dirs for this
	// tool's own borg invocations -- kept separate from any other borg
	// usage on the host so a crash-recovery reset only ever affects
	// streamborg's own state.
	BorgCacheDir  string
	BorgConfigDir string

	// mariadb-backup connection details. mariadb-backup needs local
	// filesystem access to the datadir no matter what (it reads InnoDB
	// files directly, it isn't a purely wire-protocol backup) -- Host/Port
	// are only for the coordination connection (FLUSH/BACKUP STAGE
	// commands) when the tool runs in a separate container/namespace from
	// the server process but shares its datadir volume. Leave Host empty
	// to coordinate over the local socket instead.
	MariaDBUser     string
	MariaDBPassword string
	MariaDBHost     string
	MariaDBPort     string
	MariaDBSocket   string

	// Filesystem paths to include in the "_files" archive. Only required
	// for `run`.
	FilesPaths []string

	// Only used by `bootstrap`: one-time `juicefs format` parameters.
	JuicefsVolumeName string
	JuicefsDataBucket string
}

func FromEnv() (*Config, error) {
	cfg := &Config{
		S3Endpoint:      getenv("STREAMBORG_S3_ENDPOINT", "127.0.0.1:9000"),
		S3UseSSL:        getbool("STREAMBORG_S3_USE_SSL", false),
		S3AccessKey:     os.Getenv("STREAMBORG_S3_ACCESS_KEY"),
		S3SecretKey:     os.Getenv("STREAMBORG_S3_SECRET_KEY"),
		MetaBucket:      getenv("STREAMBORG_META_BUCKET", "borgpoc"),
		MetaKey:         getenv("STREAMBORG_META_KEY", "juicefs-meta/meta"),
		WorkDir:         getenv("STREAMBORG_WORKDIR", "/var/lib/streamborg/work"),
		BorgRepoSubpath: getenv("STREAMBORG_BORG_REPO_SUBPATH", "borgrepo"),
		BorgPassphrase:  os.Getenv("STREAMBORG_BORG_PASSPHRASE"),
		BorgCacheDir:    getenv("STREAMBORG_BORG_CACHE_DIR", "/var/lib/streamborg/borg-cache"),
		BorgConfigDir:   getenv("STREAMBORG_BORG_CONFIG_DIR", "/var/lib/streamborg/borg-config"),
		MariaDBUser:     getenv("STREAMBORG_MARIADB_USER", "root"),
		MariaDBPassword: os.Getenv("STREAMBORG_MARIADB_PASSWORD"),
		MariaDBHost:     os.Getenv("STREAMBORG_MARIADB_HOST"),
		MariaDBPort:     os.Getenv("STREAMBORG_MARIADB_PORT"),
		MariaDBSocket:   os.Getenv("STREAMBORG_MARIADB_SOCKET"),
	}
	cfg.JuicefsVolumeName = getenv("STREAMBORG_JUICEFS_VOLUME_NAME", "streamborg-vol")
	cfg.JuicefsDataBucket = getenv("STREAMBORG_JUICEFS_DATA_BUCKET", cfg.MetaBucket)

	if paths := os.Getenv("STREAMBORG_FILES_PATHS"); paths != "" {
		for _, p := range strings.Split(paths, ":") {
			p = strings.TrimSpace(p)
			if p != "" {
				cfg.FilesPaths = append(cfg.FilesPaths, p)
			}
		}
	}

	if cfg.S3AccessKey == "" || cfg.S3SecretKey == "" {
		return nil, fmt.Errorf("STREAMBORG_S3_ACCESS_KEY and STREAMBORG_S3_SECRET_KEY are required")
	}
	if cfg.BorgPassphrase == "" {
		return nil, fmt.Errorf("STREAMBORG_BORG_PASSPHRASE is required")
	}
	// FilesPaths is only meaningful for `run`; validated there, not here,
	// since `bootstrap` and `mount`/`umount` don't need it.

	return cfg, nil
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getbool(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}
