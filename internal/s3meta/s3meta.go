// Package s3meta persists the JuiceFS SQLite metadata file as a set of
// plain S3 objects, independent of the JuiceFS volume it describes -- it
// must be fetchable before anything can be mounted, so it cannot live
// inside the filesystem it bootstraps.
//
// SQLite keeps more than one file on disk depending on journal mode and
// shutdown timing: the main .db file, and potentially a "-wal"/"-shm" pair
// (WAL mode) or a "-journal" file (DELETE mode, present only around an
// in-flight transaction). Treating only the main file as "the" snapshot is
// a correctness bug -- a sidecar can hold data the main file doesn't have
// yet. So the whole matching file set is always copied together as one
// atomic bundle, keyed by prefix rather than by a single fixed name.
package s3meta

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

var ErrNoSnapshot = errors.New("s3meta: no metadata snapshot found at configured bucket/prefix")

type Store struct {
	client *minio.Client
	bucket string
	prefix string // e.g. "juicefs-meta/meta" -> objects "juicefs-meta/meta", "juicefs-meta/meta-wal", ...
}

func New(endpoint string, useSSL bool, accessKey, secretKey, bucket, prefix string) (*Store, error) {
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(accessKey, secretKey, ""),
		Secure: useSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("s3meta: create client: %w", err)
	}
	return &Store{client: client, bucket: bucket, prefix: prefix}, nil
}

// Fetch downloads the full metadata file set (main db + any sidecars) into
// localBase's directory, named localBase plus whatever suffix each object
// had. Returns ErrNoSnapshot if the main object doesn't exist yet
// (first-ever run against a fresh bucket).
func (s *Store) Fetch(ctx context.Context, localBase string) error {
	objects := s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: s.prefix})

	foundMain := false
	for obj := range objects {
		if obj.Err != nil {
			if minio.ToErrorResponse(obj.Err).Code == "NoSuchBucket" {
				return ErrNoSnapshot
			}
			return fmt.Errorf("s3meta: list %s/%s*: %w", s.bucket, s.prefix, obj.Err)
		}
		suffix := strings.TrimPrefix(obj.Key, s.prefix)
		if suffix != "" && !strings.HasPrefix(suffix, "-") {
			continue // not part of this file set (e.g. a sibling key sharing the prefix)
		}
		if suffix == "" {
			foundMain = true
		}
		dest := localBase + suffix
		if err := s.client.FGetObject(ctx, s.bucket, obj.Key, dest, minio.GetObjectOptions{}); err != nil {
			return fmt.Errorf("s3meta: fetch %s/%s: %w", s.bucket, obj.Key, err)
		}
	}

	if !foundMain {
		return ErrNoSnapshot
	}
	return nil
}

// Push uploads the full metadata file set found next to localBase (the
// main db file plus any "-wal"/"-shm"/"-journal" sidecars currently on
// disk), overwriting the previous snapshot. If historyPrefix is set, also
// keeps a dated copy of just the main file for manual rollback.
func (s *Store) Push(ctx context.Context, localBase, historyPrefix string) error {
	dir, base := filepath.Split(localBase)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("s3meta: read %s: %w", dir, err)
	}

	pushedMain := false
	currentSuffixes := map[string]bool{}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		var suffix string
		switch {
		case name == base:
			suffix = ""
		case strings.HasPrefix(name, base+"-"):
			suffix = strings.TrimPrefix(name, base)
		default:
			continue
		}
		key := s.prefix + suffix
		if _, err := s.client.FPutObject(ctx, s.bucket, key, filepath.Join(dir, name), minio.PutObjectOptions{}); err != nil {
			if suffix != "" && errors.Is(err, os.ErrNotExist) {
				// A sidecar (e.g. a DELETE-mode rollback journal) can be
				// removed by SQLite itself between ReadDir and here, on
				// its own commit -- that's the file becoming irrelevant,
				// not a failure, so just leave it out of currentSuffixes
				// (any stale remote copy still gets cleaned up below).
				continue
			}
			return fmt.Errorf("s3meta: push %s/%s: %w", s.bucket, key, err)
		}
		currentSuffixes[suffix] = true
		if suffix == "" {
			pushedMain = true
		}
	}
	if !pushedMain {
		return fmt.Errorf("s3meta: no main metadata file %s found next to expected sidecars", localBase)
	}

	// Remove any remote sidecar left over from a previous run that no
	// longer has a corresponding local file (e.g. a stale "-wal" or
	// "-journal" from a prior push) -- otherwise the next Fetch would pull
	// it down next to a newer main file and hand SQLite a mismatched set.
	objects := s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: s.prefix})
	for obj := range objects {
		if obj.Err != nil {
			return fmt.Errorf("s3meta: list %s/%s* for stale-sidecar cleanup: %w", s.bucket, s.prefix, obj.Err)
		}
		suffix := strings.TrimPrefix(obj.Key, s.prefix)
		if suffix != "" && !strings.HasPrefix(suffix, "-") {
			continue // unrelated key sharing the prefix, leave it alone
		}
		if !currentSuffixes[suffix] {
			if err := s.client.RemoveObject(ctx, s.bucket, obj.Key, minio.RemoveObjectOptions{}); err != nil {
				return fmt.Errorf("s3meta: remove stale sidecar %s/%s: %w", s.bucket, obj.Key, err)
			}
		}
	}

	if historyPrefix != "" {
		if _, err := s.client.FPutObject(ctx, s.bucket, historyPrefix, localBase, minio.PutObjectOptions{}); err != nil {
			return fmt.Errorf("s3meta: push history copy %s/%s: %w", s.bucket, historyPrefix, err)
		}
	}
	return nil
}
