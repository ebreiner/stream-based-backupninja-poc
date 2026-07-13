// Package borgrepo wraps the borg CLI for the two-archive-per-generation
// model: one "_mariadb" archive (a streamed mariadb-backup, all-or-nothing
// via --content-from-command) and one "_files" archive (a normal recursive
// borg create, keeping borg's files cache and per-path restore).
package borgrepo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

const (
	MariaDBSuffix = "_mariadb"
	FilesSuffix   = "_files"
)

type Repo struct {
	Path       string // filesystem path to the repo (inside the juicefs mount)
	Passphrase string

	// Dedicated cache/config dirs for this tool's own borg invocations,
	// isolated from any other borg usage on the host. Kept outside the
	// per-run ephemeral workdir (so normal runs benefit from a warm
	// cache), but deliberately wipeable on their own after a crash --
	// see CrashRecoveryReset.
	CacheDir  string
	ConfigDir string
}

func (r *Repo) env() []string {
	env := append(os.Environ(),
		"BORG_PASSPHRASE="+r.Passphrase,
		// The repo is intentionally mounted at a different local path on
		// every run (a fresh ephemeral mountpoint, or a different host
		// entirely) -- that's expected here, not the "repo silently
		// swapped underneath you" scenario this check exists to catch, so
		// relocation must be allowed.
		"BORG_RELOCATED_REPO_ACCESS_IS_OK=yes",
	)
	if r.CacheDir != "" {
		env = append(env, "BORG_CACHE_DIR="+r.CacheDir)
	}
	if r.ConfigDir != "" {
		env = append(env, "BORG_CONFIG_DIR="+r.ConfigDir)
	}
	return env
}

// CrashRecoveryReset wipes this tool's dedicated borg cache/security state.
// A hard kill mid `borg create` can leave the local cache believing it saw
// a repository state that never actually got committed, which trips borg's
// anti-rollback check ("cache ... is newer than repository") on the next
// run even though nothing adversarial happened. The cache is purely a
// local performance optimization -- wiping it just costs one slower
// re-sync from the repo's own (authoritative) state, so it's the correct
// response after a detected crash, not just a workaround.
func (r *Repo) CrashRecoveryReset() error {
	for _, dir := range []string{r.CacheDir, r.ConfigDir} {
		if dir == "" {
			continue
		}
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("borgrepo: reset %s: %w", dir, err)
		}
	}
	return nil
}

func (r *Repo) run(ctx context.Context, extraEnv []string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "borg", args...)
	cmd.Env = append(r.env(), extraEnv...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("borg %s: %w\n%s", strings.Join(args, " "), err, out)
	}
	return out, nil
}

// runStdout keeps stdout and stderr separate, for commands whose stdout
// must be parsed as machine-readable output (e.g. `list --json`) -- borg
// can print human warnings (like the relocated-repo notice) to stderr even
// on success, which would otherwise get interleaved into the JSON.
func (r *Repo) runStdout(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "borg", args...)
	cmd.Env = r.env()
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("borg %s: %w\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return []byte(stdout.String()), nil
}

// Init runs `borg init`, used once during `streamborg bootstrap`.
func (r *Repo) Init(ctx context.Context) error {
	_, err := r.run(ctx, nil, "init", "--encryption=repokey-blake2", r.Path)
	return err
}

// CreateFromCommand runs `borg create --content-from-command`, so borg
// itself guarantees no archive is created if command exits non-zero --
// there is no partial/invalid archive to clean up on failure. extraEnv is
// appended to the environment borg execs `command` with (e.g. MYSQL_PWD),
// kept separate from the borg-specific env so it never leaks into other
// borg invocations on this Repo.
func (r *Repo) CreateFromCommand(ctx context.Context, archiveName, stdinName, timestamp string, command []string, extraEnv []string) error {
	args := []string{
		"create",
		"--stats",
		"--content-from-command",
		"--stdin-name", stdinName,
		"--timestamp", timestamp,
		fmt.Sprintf("%s::%s", r.Path, archiveName),
		"--",
	}
	args = append(args, command...)
	_, err := r.run(ctx, extraEnv, args...)
	return err
}

// CreateFiles runs a normal `borg create` over real filesystem paths,
// keeping borg's files cache (skip unchanged files) and native per-path
// restore -- the two things a synthetic single-stream archive would lose.
//
// borg's exit code distinguishes a hard failure (2: no archive was
// created) from a warning (1: e.g. one path vanished mid-backup, but the
// archive was still committed with everything else it could read).
// createdWithWarnings reports the latter case, since the caller needs to
// know whether an archive now exists before deciding whether to roll
// anything back.
func (r *Repo) CreateFiles(ctx context.Context, archiveName, timestamp string, paths []string) (createdWithWarnings bool, err error) {
	args := []string{
		"create",
		"--stats",
		"--timestamp", timestamp,
		fmt.Sprintf("%s::%s", r.Path, archiveName),
	}
	args = append(args, paths...)
	_, err = r.run(ctx, nil, args...)
	if err == nil {
		return false, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return true, err
	}
	return false, err
}

// Delete removes an archive, used to clean up an orphaned "_mariadb"
// archive whose paired "_files" archive failed to be created.
func (r *Repo) Delete(ctx context.Context, archiveName string) error {
	_, err := r.run(ctx, nil, "delete", fmt.Sprintf("%s::%s", r.Path, archiveName))
	return err
}

type Archive struct {
	Name  string `json:"name"`
	Start string `json:"start"`
}

type listOutput struct {
	Archives []Archive `json:"archives"`
}

func (r *Repo) ListArchives(ctx context.Context) ([]Archive, error) {
	out, err := r.runStdout(ctx, "list", "--json", r.Path)
	if err != nil {
		return nil, err
	}
	var parsed listOutput
	if err := json.Unmarshal(out, &parsed); err != nil {
		return nil, fmt.Errorf("borgrepo: parse borg list --json output: %w", err)
	}
	return parsed.Archives, nil
}

// FindOrphans returns generation IDs that have one series' archive but not
// its pair -- the state a hard-killed run between the two `borg create`
// calls can leave behind, which `--content-from-command`'s own guarantee
// does not cover.
func FindOrphans(archives []Archive) (orphanArchiveNames []string) {
	hasMariaDB := map[string]bool{}
	hasFiles := map[string]bool{}
	for _, a := range archives {
		switch {
		case strings.HasSuffix(a.Name, MariaDBSuffix):
			hasMariaDB[strings.TrimSuffix(a.Name, MariaDBSuffix)] = true
		case strings.HasSuffix(a.Name, FilesSuffix):
			hasFiles[strings.TrimSuffix(a.Name, FilesSuffix)] = true
		}
	}
	for gen := range hasMariaDB {
		if !hasFiles[gen] {
			orphanArchiveNames = append(orphanArchiveNames, gen+MariaDBSuffix)
		}
	}
	for gen := range hasFiles {
		if !hasMariaDB[gen] {
			orphanArchiveNames = append(orphanArchiveNames, gen+FilesSuffix)
		}
	}
	return orphanArchiveNames
}
