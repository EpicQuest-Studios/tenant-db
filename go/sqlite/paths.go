package sqlite

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// CanonicalDatabasePath resolves the only canonical serving path for a SQLite
// database file. databaseId is already safe, but it is validated again at this
// trust boundary. Symlink components beneath the storage root are rejected.
func CanonicalDatabasePath(storageRoot string, shardID uint32, databaseID core.DatabaseId) (string, error) {
	if err := core.ValidateVirtualShardId(shardID); err != nil {
		return "", err
	}
	if err := databaseID.Validate(); err != nil {
		return "", err
	}
	root, err := canonicalStorageRoot(storageRoot)
	if err != nil {
		return "", err
	}
	path := filepath.Join(root, "sqlite", "shards", fmt.Sprintf("%d", shardID), string(databaseID)+".db")
	if !withinRoot(root, path) {
		return "", fmt.Errorf("database path escapes storage root")
	}
	if err := rejectSymlinkComponents(root, path); err != nil {
		return "", err
	}
	return path, nil
}

func canonicalStorageRoot(storageRoot string) (string, error) {
	if strings.TrimSpace(storageRoot) == "" {
		return "", fmt.Errorf("storage root must not be empty")
	}
	abs, err := filepath.Abs(storageRoot)
	if err != nil {
		return "", err
	}
	if st, err := os.Stat(abs); err == nil {
		if !st.IsDir() {
			return "", fmt.Errorf("storage root is not a directory")
		}
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			abs = resolved
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	return filepath.Clean(abs), nil
}

func withinRoot(root, path string) bool {
	root = filepath.Clean(root)
	path = filepath.Clean(path)
	return path == root || strings.HasPrefix(path, root+string(os.PathSeparator))
}

func rejectSymlinkComponents(root, target string) error {
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return fmt.Errorf("path escapes storage root")
	}
	cur := root
	for _, part := range strings.Split(rel, string(os.PathSeparator)) {
		if part == "." || part == "" {
			continue
		}
		cur = filepath.Join(cur, part)
		st, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlink path component %q is forbidden", cur)
		}
	}
	return nil
}

func prepareDatabaseDirectories(path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return err
	}
	tmp := filepath.Join(filepath.Dir(filepath.Dir(dir)), "tmp")
	_ = os.MkdirAll(tmp, 0o700)
	return nil
}

func sidecarPaths(mainPath string) []string {
	return []string{mainPath, mainPath + "-wal", mainPath + "-shm"}
}

func fsyncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = f.Sync()
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func fsyncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = f.Sync()
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// FsyncDatabaseAndDirectory fsyncs the main database file and its containing
// directory. It is used at provisioning/publication boundaries, not per query.
func FsyncDatabaseAndDirectory(_ context.Context, path string) error {
	if err := fsyncFile(path); err != nil {
		return err
	}
	return fsyncDir(filepath.Dir(path))
}

func chmodRestrictive(path string) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if st.IsDir() {
		return os.Chmod(path, 0o700)
	}
	return os.Chmod(path, 0o600)
}

// QuarantineFileSet moves the canonical .db, .db-wal and .db-shm file set as
// one logical file set to the canonical quarantine layout. quarantineID must
// already be random and free of tenant identity. The source file set must be
// verifiably closed.
func QuarantineFileSet(storageRoot string, shardID uint32, databaseID core.DatabaseId, quarantineID, reason string, operationID *core.OperationId) (*core.QuarantineRecord, error) {
	source, err := CanonicalDatabasePath(storageRoot, shardID, databaseID)
	if err != nil {
		return nil, err
	}
	return QuarantineFileSetAtPath(storageRoot, source, databaseID, quarantineID, reason, operationID)
}

// QuarantineFileSetAtPath is the storage-URI-aware form of QuarantineFileSet.
// The source path must still belong to the instance storage root; movement
// placements may use a non-canonical relative database filename, but they may
// never quarantine or mutate bytes outside the owning root. Rename and chmod
// failures are returned rather than discarded because post-commit cleanup is a
// durable recovery obligation.
func QuarantineFileSetAtPath(storageRoot, sourcePath string, databaseID core.DatabaseId, quarantineID, reason string, operationID *core.OperationId) (*core.QuarantineRecord, error) {
	if quarantineID == "" || strings.Contains(quarantineID, "/") || strings.Contains(quarantineID, "\\") || quarantineID == "." || quarantineID == ".." {
		return nil, fmt.Errorf("invalid quarantine id")
	}
	root, err := canonicalStorageRoot(storageRoot)
	if err != nil {
		return nil, err
	}
	source, err := filepath.Abs(sourcePath)
	if err != nil {
		return nil, err
	}
	source = filepath.Clean(source)
	if !withinRoot(root, source) {
		return nil, fmt.Errorf("source path escapes storage root")
	}
	if err := rejectSymlinkComponents(root, source); err != nil {
		return nil, err
	}
	qdir := filepath.Join(root, "sqlite", "quarantine", string(databaseID), quarantineID)
	if !withinRoot(root, qdir) {
		return nil, fmt.Errorf("quarantine path escapes storage root")
	}
	if err := rejectSymlinkComponents(root, qdir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(qdir, 0o700); err != nil {
		return nil, err
	}
	for _, src := range sidecarPaths(source) {
		if _, err := os.Lstat(src); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		dst := filepath.Join(qdir, filepath.Base(src))
		if _, err := os.Lstat(dst); err == nil {
			if err := os.Remove(dst); err != nil {
				return nil, err
			}
		} else if !os.IsNotExist(err) {
			return nil, err
		}
		if err := os.Rename(src, dst); err != nil {
			return nil, err
		}
		if err := chmodRestrictive(dst); err != nil {
			return nil, err
		}
	}
	if err := fsyncDir(filepath.Dir(source)); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err := fsyncDir(qdir); err != nil {
		return nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	return &core.QuarantineRecord{
		QuarantineId: quarantineID,
		OriginalPath: source,
		CurrentPath:  filepath.Join(qdir, filepath.Base(source)),
		Reason:       reason,
		OperationId:  operationID,
		State:        "quarantined",
		CreatedAt:    now,
		ExpiresAt:    now.Add(7 * 24 * time.Hour),
		Disposition:  "retention-purge",
	}, nil
}

func fileSHA256(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func walSidecarState(mainPath string) string {
	wal := mainPath + "-wal"
	st, err := os.Stat(wal)
	if err != nil {
		if os.IsNotExist(err) {
			return "wal-absent"
		}
		return "unknown"
	}
	if st.Size() == 0 {
		return "wal-empty"
	}
	return "wal-present"
}
