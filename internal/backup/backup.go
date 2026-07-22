// Package backup implements verified cold backups for warrenmq storage.
package backup

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/maciej/warrenmq/internal/storage"
	versionpkg "github.com/maciej/warrenmq/internal/version"
	"golang.org/x/sys/unix"
)

const (
	archiveRoot = "warrenmq-backup"
	format      = "warrenmq-cold-backup-v1"
	maxFiles    = 1_000_000
	maxFileSize = int64(64 << 30)
)

// Manifest describes a backup independently of the checksum inventory.
type Manifest struct {
	Format        string    `json:"format"`
	BrokerVersion string    `json:"broker_version"`
	SchemaVersion string    `json:"schema_version"`
	CreatedAt     time.Time `json:"created_at"`
	FileCount     int       `json:"file_count"`
}

// Create writes a verified cold backup. Opening the source database provides
// an exclusive-lock check, so a running broker causes this operation to fail.
func Create(dataDir, output string) error {
	dataDir, err := validateAbsoluteDirectory(dataDir, false)
	if err != nil {
		return fmt.Errorf("source: %w", err)
	}
	output, err = validateAbsoluteNewFile(output)
	if err != nil {
		return fmt.Errorf("output: %w", err)
	}
	store, err := storage.Open(dataDir)
	if err != nil {
		return fmt.Errorf("source database must be stopped and readable: %w", err)
	}
	version, versionErr := store.Version()
	violations, invariantErr := store.CheckInvariants()
	closeErr := store.Close()
	if versionErr != nil {
		return fmt.Errorf("read source schema: %w", versionErr)
	}
	if version != versionpkg.Schema {
		return fmt.Errorf("schema mismatch: got %q, expected %q", version, versionpkg.Schema)
	}
	if invariantErr != nil {
		return fmt.Errorf("check source invariants: %w", invariantErr)
	}
	if len(violations) != 0 {
		return fmt.Errorf("source has %d invariant violation(s): %s", len(violations), violations[0])
	}
	if closeErr != nil {
		return fmt.Errorf("close source database: %w", closeErr)
	}
	lock, err := os.Open(dataDir)
	if err != nil {
		return fmt.Errorf("open source directory lock: %w", err)
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("source database started while preparing backup: %w", err)
	}
	defer unix.Flock(int(lock.Fd()), unix.LOCK_UN)

	files, hashes, err := inventory(dataDir)
	if err != nil {
		return err
	}
	manifest, err := json.MarshalIndent(Manifest{
		Format: format, BrokerVersion: versionpkg.Product, SchemaVersion: versionpkg.Schema,
		CreatedAt: time.Now().UTC(), FileCount: len(files),
	}, "", "  ")
	if err != nil {
		return err
	}
	manifest = append(manifest, '\n')
	checksums := checksumFile(files, hashes, manifest)

	temporary, err := os.CreateTemp(filepath.Dir(output), ".warrenmq-backup-*.tmp")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := writeArchive(temporary, dataDir, files, manifest, checksums); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporaryName, output); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(output))
}

// Verify validates archive layout, checksums, schema, database readability,
// and storage invariants without changing the source archive.
func Verify(archive string) error {
	archive, err := validateAbsoluteRegularFile(archive)
	if err != nil {
		return err
	}
	temporary, err := os.MkdirTemp("", "warrenmq-verify-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temporary)
	dataDir, err := extractAndVerify(archive, temporary)
	if err != nil {
		return err
	}
	return verifyDatabase(dataDir)
}

// Restore verifies an archive in a staging directory and atomically replaces
// an existing empty target directory with the verified data directory.
func Restore(archive, target string) error {
	archive, err := validateAbsoluteRegularFile(archive)
	if err != nil {
		return err
	}
	target, err = validateAbsoluteDirectory(target, true)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	parent := filepath.Dir(target)
	staging, err := os.MkdirTemp(parent, ".warrenmq-restore-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	dataDir, err := extractAndVerify(archive, staging)
	if err != nil {
		return err
	}
	if err := verifyDatabase(dataDir); err != nil {
		return err
	}
	if err := ensureEmpty(target); err != nil {
		return err
	}
	if err := os.Remove(target); err != nil {
		return fmt.Errorf("remove empty target: %w", err)
	}
	if err := os.Rename(dataDir, target); err != nil {
		_ = os.Mkdir(target, 0o750)
		return fmt.Errorf("install restored database: %w", err)
	}
	return syncDirectory(parent)
}

func extractAndVerify(archive, destination string) (string, error) {
	file, err := os.Open(archive)
	if err != nil {
		return "", err
	}
	defer file.Close()
	gz, err := gzip.NewReader(file)
	if err != nil {
		return "", err
	}
	defer gz.Close()
	reader := tar.NewReader(gz)
	seen := make(map[string]struct{})
	for count := 0; ; count++ {
		if count > maxFiles+10 {
			return "", errors.New("archive has too many entries")
		}
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
		clean := path.Clean(header.Name)
		if clean == "." || path.IsAbs(header.Name) || clean != header.Name || strings.HasPrefix(clean, "../") {
			return "", fmt.Errorf("unsafe archive path %q", header.Name)
		}
		if clean != archiveRoot && !strings.HasPrefix(clean, archiveRoot+"/") {
			return "", fmt.Errorf("unexpected archive root %q", header.Name)
		}
		if _, duplicate := seen[clean]; duplicate {
			return "", fmt.Errorf("duplicate archive path %q", clean)
		}
		seen[clean] = struct{}{}
		diskPath := filepath.Join(destination, filepath.FromSlash(clean))
		if !pathWithin(destination, diskPath) {
			return "", fmt.Errorf("unsafe archive path %q", header.Name)
		}
		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(diskPath, 0o750); err != nil {
				return "", err
			}
		case tar.TypeReg, tar.TypeRegA:
			if header.Size < 0 || header.Size > maxFileSize {
				return "", fmt.Errorf("unsafe file size for %q", header.Name)
			}
			if err := os.MkdirAll(filepath.Dir(diskPath), 0o750); err != nil {
				return "", err
			}
			out, err := os.OpenFile(diskPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
			if err != nil {
				return "", err
			}
			_, copyErr := io.CopyN(out, reader, header.Size)
			closeErr := out.Close()
			if copyErr != nil {
				return "", copyErr
			}
			if closeErr != nil {
				return "", closeErr
			}
		default:
			return "", fmt.Errorf("unsupported archive entry type for %q", header.Name)
		}
	}
	bundle := filepath.Join(destination, archiveRoot)
	dataDir := filepath.Join(bundle, "data")
	manifestPath := filepath.Join(bundle, "manifest.json")
	checksumsPath := filepath.Join(bundle, "SHA256SUMS")
	if err := verifyManifest(manifestPath, checksumsPath, dataDir); err != nil {
		return "", err
	}
	return dataDir, nil
}

func verifyManifest(manifestPath, checksumsPath, dataDir string) error {
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		return fmt.Errorf("read manifest: %w", err)
	}
	var manifest Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return fmt.Errorf("decode manifest: %w", err)
	}
	if manifest.Format != format || manifest.SchemaVersion != versionpkg.Schema {
		return fmt.Errorf("backup format or schema mismatch: format=%q schema=%q", manifest.Format, manifest.SchemaVersion)
	}
	files, hashes, err := inventory(dataDir)
	if err != nil {
		return err
	}
	if manifest.FileCount != len(files) {
		return fmt.Errorf("file count mismatch: manifest=%d actual=%d", manifest.FileCount, len(files))
	}
	expected := checksumFile(files, hashes, manifestBytes)
	actual, err := os.ReadFile(checksumsPath)
	if err != nil {
		return fmt.Errorf("read checksums: %w", err)
	}
	if string(actual) != string(expected) {
		return errors.New("checksum inventory mismatch")
	}
	return nil
}

func verifyDatabase(dataDir string) error {
	store, err := storage.Open(dataDir)
	if err != nil {
		return fmt.Errorf("open restored database: %w", err)
	}
	defer store.Close()
	version, err := store.Version()
	if err != nil {
		return err
	}
	if version != versionpkg.Schema {
		return fmt.Errorf("restored schema mismatch: got %q, expected %q", version, versionpkg.Schema)
	}
	violations, err := store.CheckInvariants()
	if err != nil {
		return err
	}
	if len(violations) != 0 {
		return fmt.Errorf("restored database has %d invariant violation(s): %s", len(violations), violations[0])
	}
	return nil
}

func inventory(root string) ([]string, map[string]string, error) {
	var files []string
	hashes := make(map[string]string)
	err := filepath.WalkDir(root, func(filePath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if filePath == root {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 || (!info.Mode().IsRegular() && !info.IsDir()) {
			return fmt.Errorf("unsupported source entry %q", filePath)
		}
		if info.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(root, filePath)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		digest, err := hashFile(filePath)
		if err != nil {
			return err
		}
		files = append(files, relative)
		hashes[relative] = digest
		return nil
	})
	sort.Strings(files)
	return files, hashes, err
}

func checksumFile(files []string, hashes map[string]string, manifest []byte) []byte {
	var builder strings.Builder
	for _, name := range files {
		fmt.Fprintf(&builder, "%s  data/%s\n", hashes[name], name)
	}
	digest := sha256.Sum256(manifest)
	fmt.Fprintf(&builder, "%s  manifest.json\n", hex.EncodeToString(digest[:]))
	return []byte(builder.String())
}

func writeArchive(output *os.File, dataDir string, files []string, manifest, checksums []byte) error {
	gz := gzip.NewWriter(output)
	tarWriter := tar.NewWriter(gz)
	closeAll := func() error {
		if err := tarWriter.Close(); err != nil {
			return err
		}
		return gz.Close()
	}
	for _, directory := range []string{archiveRoot, archiveRoot + "/data"} {
		if err := tarWriter.WriteHeader(&tar.Header{Name: directory, Typeflag: tar.TypeDir, Mode: 0o750}); err != nil {
			return err
		}
	}
	for _, name := range files {
		filePath := filepath.Join(dataDir, filepath.FromSlash(name))
		info, err := os.Stat(filePath)
		if err != nil {
			return err
		}
		header := &tar.Header{Name: archiveRoot + "/data/" + name, Typeflag: tar.TypeReg, Mode: 0o640, Size: info.Size()}
		if err := tarWriter.WriteHeader(header); err != nil {
			return err
		}
		file, err := os.Open(filePath)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(tarWriter, file)
		closeErr := file.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	for name, contents := range map[string][]byte{"manifest.json": manifest, "SHA256SUMS": checksums} {
		header := &tar.Header{Name: archiveRoot + "/" + name, Typeflag: tar.TypeReg, Mode: 0o640, Size: int64(len(contents))}
		if err := tarWriter.WriteHeader(header); err != nil {
			return err
		}
		if _, err := tarWriter.Write(contents); err != nil {
			return err
		}
	}
	return closeAll()
}

func hashFile(name string) (string, error) {
	file, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, bufio.NewReader(file)); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func validateAbsoluteDirectory(name string, requireEmpty bool) (string, error) {
	if !filepath.IsAbs(name) || filepath.Clean(name) == string(filepath.Separator) {
		return "", errors.New("path must be absolute and must not be the filesystem root")
	}
	info, err := os.Lstat(name)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("path must be a non-symlink directory")
	}
	resolved, err := filepath.EvalSymlinks(name)
	if err != nil {
		return "", err
	}
	if requireEmpty {
		if err := ensureEmpty(resolved); err != nil {
			return "", err
		}
	}
	return resolved, nil
}

func validateAbsoluteRegularFile(name string) (string, error) {
	if !filepath.IsAbs(name) {
		return "", errors.New("path must be absolute")
	}
	info, err := os.Lstat(name)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("path must be a non-symlink regular file")
	}
	return filepath.EvalSymlinks(name)
}

func validateAbsoluteNewFile(name string) (string, error) {
	if !filepath.IsAbs(name) || filepath.Clean(name) == string(filepath.Separator) {
		return "", errors.New("path must be an absolute non-root path")
	}
	if _, err := os.Lstat(name); err == nil {
		return "", errors.New("path already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(name))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(name)), nil
}

func ensureEmpty(directory string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return errors.New("directory is not empty")
	}
	return nil
}

func pathWithin(root, candidate string) bool {
	relative, err := filepath.Rel(root, candidate)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func syncDirectory(directory string) error {
	file, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}
