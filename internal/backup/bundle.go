package backup

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/maciej/warrenmq/internal/storage"
	versionpkg "github.com/maciej/warrenmq/internal/version"
	_ "modernc.org/sqlite"
	modernsqlite "modernc.org/sqlite"
)

const (
	systemArchiveRoot       = "warrenmq-system-backup"
	systemFormat            = "warrenmq-system-backup-v1"
	applicationSchema       = 1
	applicationDatabaseName = "tasks.db"
)

var applicationTables = map[string][]string{
	"task_submissions": {
		"task_id", "payload_json", "payload_hash", "status", "publish_attempts",
		"execution_attempts", "next_publish_at", "lease_until", "last_error",
		"result_json", "error_json", "created_at", "updated_at",
	},
	"task_executions": {
		"task_id", "status", "result", "updated_at", "payload_hash", "error", "attempts",
	},
	"business_effects": {"task_id", "value", "created_at"},
	"task_failures":    {"task_id", "kind", "detail", "message_body", "created_at"},
}

// SystemManifest describes the broker and application database captured in a
// single cold-backup bundle.
type SystemManifest struct {
	Format                   string         `json:"format"`
	BrokerVersion            string         `json:"broker_version"`
	BrokerSchemaVersion      string         `json:"broker_schema_version"`
	ApplicationSchemaVersion int            `json:"application_schema_version"`
	CreatedAt                time.Time      `json:"created_at"`
	FileCount                int            `json:"file_count"`
	TableCounts              map[string]int `json:"table_counts"`
}

type bundleContents struct {
	root        string
	broker      string
	application string
	manifest    SystemManifest
}

type sqliteBackuper interface {
	NewBackup(string) (*modernsqlite.Backup, error)
}

// CreateBundle creates a single verified cold backup containing BadgerDB and
// a consistent SQLite snapshot produced through SQLite's backup API.
func CreateBundle(brokerData, applicationDB, output string) error {
	brokerData, err := validateAbsoluteDirectory(brokerData, false)
	if err != nil {
		return fmt.Errorf("broker data: %w", err)
	}
	applicationDB, err = validateAbsoluteRegularFile(applicationDB)
	if err != nil {
		return fmt.Errorf("application database: %w", err)
	}
	output, err = validateAbsoluteNewFile(output)
	if err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if pathWithin(brokerData, output) || applicationDB == output {
		return errors.New("output must be outside both source components")
	}

	brokerStore, err := storage.OpenReadOnly(brokerData)
	if err != nil {
		return fmt.Errorf("broker database must be stopped and readable: %w", err)
	}
	defer brokerStore.Close()
	brokerSchema, err := verifyStore(brokerStore)
	if err != nil {
		return fmt.Errorf("verify broker database: %w", err)
	}

	staging, err := os.MkdirTemp(filepath.Dir(output), ".warrenmq-system-backup-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	snapshot := filepath.Join(staging, applicationDatabaseName)
	if err := createSQLiteSnapshot(applicationDB, snapshot); err != nil {
		return fmt.Errorf("snapshot application database: %w", err)
	}
	tableCounts, err := verifySQLite(snapshot)
	if err != nil {
		return fmt.Errorf("verify application snapshot: %w", err)
	}

	brokerFiles, brokerHashes, err := inventory(brokerData)
	if err != nil {
		return fmt.Errorf("inventory broker data: %w", err)
	}
	applicationHash, err := hashFile(snapshot)
	if err != nil {
		return err
	}
	manifest := SystemManifest{
		Format:                   systemFormat,
		BrokerVersion:            versionpkg.Product,
		BrokerSchemaVersion:      brokerSchema,
		ApplicationSchemaVersion: applicationSchema,
		CreatedAt:                time.Now().UTC(),
		FileCount:                len(brokerFiles) + 1,
		TableCounts:              tableCounts,
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	manifestBytes = append(manifestBytes, '\n')
	checksums := systemChecksums(brokerFiles, brokerHashes, applicationHash, manifestBytes)

	temporary, err := os.CreateTemp(filepath.Dir(output), ".warrenmq-system-archive-*.tmp")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := writeSystemArchive(temporary, brokerData, snapshot, brokerFiles, manifestBytes, checksums); err != nil {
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

// VerifyBundle verifies checksums, schemas, integrity, invariants, and table
// counts without changing the archive.
func VerifyBundle(archive string) error {
	archive, err := validateAbsoluteRegularFile(archive)
	if err != nil {
		return err
	}
	staging, err := os.MkdirTemp("", "warrenmq-system-verify-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	contents, err := extractSystemBundle(archive, staging)
	if err != nil {
		return err
	}
	return verifyBundleContents(contents)
}

// RestoreBundle stages and verifies both components before installing either
// one. Both targets must be existing empty directories.
func RestoreBundle(archive, brokerTarget, applicationTarget string) error {
	archive, err := validateAbsoluteRegularFile(archive)
	if err != nil {
		return err
	}
	brokerTarget, err = validateAbsoluteDirectory(brokerTarget, true)
	if err != nil {
		return fmt.Errorf("broker target: %w", err)
	}
	applicationTarget, err = validateAbsoluteDirectory(applicationTarget, true)
	if err != nil {
		return fmt.Errorf("application target: %w", err)
	}
	if brokerTarget == applicationTarget || pathWithin(brokerTarget, applicationTarget) || pathWithin(applicationTarget, brokerTarget) {
		return errors.New("restore targets must be distinct, non-overlapping directories")
	}

	extraction, err := os.MkdirTemp("", "warrenmq-system-restore-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(extraction)
	contents, err := extractSystemBundle(archive, extraction)
	if err != nil {
		return err
	}
	if err := verifyBundleContents(contents); err != nil {
		return err
	}

	brokerStage, err := os.MkdirTemp(filepath.Dir(brokerTarget), ".warrenmq-broker-stage-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(brokerStage)
	applicationStage, err := os.MkdirTemp(filepath.Dir(applicationTarget), ".warrenmq-application-stage-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(applicationStage)
	if err := copyTree(contents.broker, brokerStage); err != nil {
		return err
	}
	if err := copyRegularFile(contents.application, filepath.Join(applicationStage, applicationDatabaseName)); err != nil {
		return err
	}
	staged := bundleContents{broker: brokerStage, application: filepath.Join(applicationStage, applicationDatabaseName), manifest: contents.manifest}
	if err := verifyBundleComponents(staged); err != nil {
		return fmt.Errorf("verify staged restore: %w", err)
	}
	if err := ensureEmpty(brokerTarget); err != nil {
		return fmt.Errorf("broker target changed during restore: %w", err)
	}
	if err := ensureEmpty(applicationTarget); err != nil {
		return fmt.Errorf("application target changed during restore: %w", err)
	}
	return installBundleTargets(brokerStage, applicationStage, brokerTarget, applicationTarget)
}

func createSQLiteSnapshot(source, destination string) (finalErr error) {
	dsn := (&url.URL{Scheme: "file", Path: source}).String() + "?mode=rw&_pragma=busy_timeout(0)"
	database, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	database.SetMaxOpenConns(2)
	defer database.Close()
	connection, err := database.Conn(context.Background())
	if err != nil {
		return err
	}
	defer connection.Close()
	if _, err := connection.ExecContext(context.Background(), "BEGIN EXCLUSIVE"); err != nil {
		return fmt.Errorf("application database is busy or unavailable: %w", err)
	}
	defer func() {
		if finalErr != nil {
			_, _ = connection.ExecContext(context.Background(), "ROLLBACK")
		}
	}()
	if _, err := verifySQLiteConnection(connection); err != nil {
		return err
	}
	backupConnection, err := database.Conn(context.Background())
	if err != nil {
		return err
	}
	defer backupConnection.Close()
	if err := backupConnection.Raw(func(driverConnection any) error {
		backuper, ok := driverConnection.(sqliteBackuper)
		if !ok {
			return errors.New("SQLite driver does not expose the backup API")
		}
		backup, err := backuper.NewBackup(destination)
		if err != nil {
			return err
		}
		for more := true; more; {
			more, err = backup.Step(-1)
			if err != nil {
				_ = backup.Finish()
				return err
			}
		}
		return backup.Finish()
	}); err != nil {
		return err
	}
	_, err = connection.ExecContext(context.Background(), "COMMIT")
	return err
}

func verifySQLite(filename string) (map[string]int, error) {
	dsn := (&url.URL{Scheme: "file", Path: filename}).String() + "?mode=ro&immutable=1&_pragma=busy_timeout(0)"
	database, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer database.Close()
	connection, err := database.Conn(context.Background())
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	return verifySQLiteConnection(connection)
}

type sqliteQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func verifySQLiteConnection(connection sqliteQuerier) (map[string]int, error) {
	var schemaVersion int
	if err := connection.QueryRowContext(context.Background(), "PRAGMA user_version").Scan(&schemaVersion); err != nil {
		return nil, err
	}
	if schemaVersion != applicationSchema {
		return nil, fmt.Errorf("application schema mismatch: got %d, expected %d", schemaVersion, applicationSchema)
	}
	rows, err := connection.QueryContext(context.Background(), "PRAGMA integrity_check")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	integrityRows := 0
	for rows.Next() {
		var result string
		if err := rows.Scan(&result); err != nil {
			return nil, err
		}
		integrityRows++
		if result != "ok" {
			return nil, fmt.Errorf("SQLite integrity check failed: %s", result)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if integrityRows != 1 {
		return nil, errors.New("SQLite integrity check returned no final result")
	}

	counts := make(map[string]int, len(applicationTables))
	for table, requiredColumns := range applicationTables {
		columns, err := sqliteColumns(connection, table)
		if err != nil {
			return nil, err
		}
		if len(columns) == 0 {
			return nil, fmt.Errorf("required SQLite table %q is missing", table)
		}
		for _, required := range requiredColumns {
			if _, ok := columns[required]; !ok {
				return nil, fmt.Errorf("required SQLite column %q.%q is missing", table, required)
			}
		}
		var count int
		query := fmt.Sprintf("SELECT COUNT(*) FROM %s", quoteSQLiteIdentifier(table))
		if err := connection.QueryRowContext(context.Background(), query).Scan(&count); err != nil {
			return nil, err
		}
		counts[table] = count
	}
	return counts, nil
}

func sqliteColumns(connection sqliteQuerier, table string) (map[string]struct{}, error) {
	rows, err := connection.QueryContext(context.Background(), "PRAGMA table_info("+quoteSQLiteIdentifier(table)+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns := make(map[string]struct{})
	for rows.Next() {
		var sequence, notNull, primaryKey int
		var name, columnType string
		var defaultValue any
		if err := rows.Scan(&sequence, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
			return nil, err
		}
		columns[name] = struct{}{}
	}
	return columns, rows.Err()
}

func quoteSQLiteIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

func verifyStore(store *storage.Store) (string, error) {
	version, err := store.Version()
	if err != nil {
		return "", err
	}
	if version != versionpkg.Schema {
		return "", fmt.Errorf("schema mismatch: got %q, expected %q", version, versionpkg.Schema)
	}
	violations, err := store.CheckInvariants()
	if err != nil {
		return "", err
	}
	if len(violations) != 0 {
		return "", fmt.Errorf("database has %d invariant violation(s): %s", len(violations), violations[0])
	}
	return version, nil
}

func systemChecksums(brokerFiles []string, brokerHashes map[string]string, applicationHash string, manifest []byte) []byte {
	var builder strings.Builder
	for _, name := range brokerFiles {
		fmt.Fprintf(&builder, "%s  broker/%s\n", brokerHashes[name], name)
	}
	fmt.Fprintf(&builder, "%s  application/%s\n", applicationHash, applicationDatabaseName)
	digest := sha256Bytes(manifest)
	fmt.Fprintf(&builder, "%s  manifest.json\n", digest)
	return []byte(builder.String())
}

func sha256Bytes(contents []byte) string {
	digest := sha256.Sum256(contents)
	return hex.EncodeToString(digest[:])
}

func writeSystemArchive(output *os.File, brokerData, applicationDB string, brokerFiles []string, manifest, checksums []byte) error {
	gzipWriter := gzip.NewWriter(output)
	tarWriter := tar.NewWriter(gzipWriter)
	closeAll := func() error {
		if err := tarWriter.Close(); err != nil {
			return err
		}
		return gzipWriter.Close()
	}
	for _, directory := range []string{systemArchiveRoot, systemArchiveRoot + "/broker", systemArchiveRoot + "/application"} {
		if err := tarWriter.WriteHeader(&tar.Header{Name: directory, Typeflag: tar.TypeDir, Mode: 0o750}); err != nil {
			return err
		}
	}
	for _, name := range brokerFiles {
		if err := writeTarFile(tarWriter, systemArchiveRoot+"/broker/"+name, filepath.Join(brokerData, filepath.FromSlash(name))); err != nil {
			return err
		}
	}
	if err := writeTarFile(tarWriter, systemArchiveRoot+"/application/"+applicationDatabaseName, applicationDB); err != nil {
		return err
	}
	for name, contents := range map[string][]byte{"manifest.json": manifest, "SHA256SUMS": checksums} {
		header := &tar.Header{Name: systemArchiveRoot + "/" + name, Typeflag: tar.TypeReg, Mode: 0o640, Size: int64(len(contents))}
		if err := tarWriter.WriteHeader(header); err != nil {
			return err
		}
		if _, err := tarWriter.Write(contents); err != nil {
			return err
		}
	}
	return closeAll()
}

func writeTarFile(writer *tar.Writer, archiveName, filename string) error {
	info, err := os.Stat(filename)
	if err != nil {
		return err
	}
	header := &tar.Header{Name: archiveName, Typeflag: tar.TypeReg, Mode: 0o640, Size: info.Size()}
	if err := writer.WriteHeader(header); err != nil {
		return err
	}
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(writer, file)
	closeErr := file.Close()
	return errors.Join(copyErr, closeErr)
}

func extractSystemBundle(archive, destination string) (bundleContents, error) {
	file, err := os.Open(archive)
	if err != nil {
		return bundleContents{}, err
	}
	defer file.Close()
	gzipReader, err := gzip.NewReader(file)
	if err != nil {
		return bundleContents{}, err
	}
	defer gzipReader.Close()
	reader := tar.NewReader(gzipReader)
	seen := make(map[string]struct{})
	for count := 0; ; count++ {
		if count > maxFiles+10 {
			return bundleContents{}, errors.New("archive has too many entries")
		}
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return bundleContents{}, err
		}
		clean := path.Clean(header.Name)
		if clean == "." || path.IsAbs(header.Name) || clean != header.Name || strings.HasPrefix(clean, "../") {
			return bundleContents{}, fmt.Errorf("unsafe archive path %q", header.Name)
		}
		if clean != systemArchiveRoot && !strings.HasPrefix(clean, systemArchiveRoot+"/") {
			return bundleContents{}, fmt.Errorf("unexpected archive root %q", header.Name)
		}
		if _, duplicate := seen[clean]; duplicate {
			return bundleContents{}, fmt.Errorf("duplicate archive path %q", clean)
		}
		seen[clean] = struct{}{}
		diskPath := filepath.Join(destination, filepath.FromSlash(clean))
		if !pathWithin(destination, diskPath) {
			return bundleContents{}, fmt.Errorf("unsafe archive path %q", header.Name)
		}
		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(diskPath, 0o750); err != nil {
				return bundleContents{}, err
			}
		case tar.TypeReg, tar.TypeRegA:
			if header.Size < 0 || header.Size > maxFileSize {
				return bundleContents{}, fmt.Errorf("unsafe file size for %q", header.Name)
			}
			if err := os.MkdirAll(filepath.Dir(diskPath), 0o750); err != nil {
				return bundleContents{}, err
			}
			output, err := os.OpenFile(diskPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
			if err != nil {
				return bundleContents{}, err
			}
			_, copyErr := io.CopyN(output, reader, header.Size)
			closeErr := output.Close()
			if err := errors.Join(copyErr, closeErr); err != nil {
				return bundleContents{}, err
			}
		default:
			return bundleContents{}, fmt.Errorf("unsupported archive entry type for %q", header.Name)
		}
	}
	root := filepath.Join(destination, systemArchiveRoot)
	manifestBytes, err := os.ReadFile(filepath.Join(root, "manifest.json"))
	if err != nil {
		return bundleContents{}, fmt.Errorf("read manifest: %w", err)
	}
	var manifest SystemManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return bundleContents{}, fmt.Errorf("decode manifest: %w", err)
	}
	contents := bundleContents{
		root: root, broker: filepath.Join(root, "broker"),
		application: filepath.Join(root, "application", applicationDatabaseName), manifest: manifest,
	}
	if err := verifySystemChecksums(contents, manifestBytes); err != nil {
		return bundleContents{}, err
	}
	return contents, nil
}

func verifySystemChecksums(contents bundleContents, manifestBytes []byte) error {
	if contents.manifest.Format != systemFormat || contents.manifest.BrokerSchemaVersion != versionpkg.Schema || contents.manifest.ApplicationSchemaVersion != applicationSchema {
		return fmt.Errorf("system backup format or schema mismatch: format=%q broker=%q application=%d", contents.manifest.Format, contents.manifest.BrokerSchemaVersion, contents.manifest.ApplicationSchemaVersion)
	}
	brokerFiles, brokerHashes, err := inventory(contents.broker)
	if err != nil {
		return err
	}
	applicationHash, err := hashFile(contents.application)
	if err != nil {
		return fmt.Errorf("application component: %w", err)
	}
	if contents.manifest.FileCount != len(brokerFiles)+1 {
		return fmt.Errorf("file count mismatch: manifest=%d actual=%d", contents.manifest.FileCount, len(brokerFiles)+1)
	}
	expected := systemChecksums(brokerFiles, brokerHashes, applicationHash, manifestBytes)
	actual, err := os.ReadFile(filepath.Join(contents.root, "SHA256SUMS"))
	if err != nil {
		return fmt.Errorf("read checksums: %w", err)
	}
	if string(actual) != string(expected) {
		return errors.New("checksum inventory mismatch")
	}
	return nil
}

func verifyBundleContents(contents bundleContents) error {
	return verifyBundleComponents(contents)
}

func verifyBundleComponents(contents bundleContents) error {
	store, err := storage.OpenReadOnly(contents.broker)
	if err != nil {
		return fmt.Errorf("open bundled broker database: %w", err)
	}
	_, verifyErr := verifyStore(store)
	closeErr := store.Close()
	if err := errors.Join(verifyErr, closeErr); err != nil {
		return fmt.Errorf("verify bundled broker database: %w", err)
	}
	counts, err := verifySQLite(contents.application)
	if err != nil {
		return fmt.Errorf("verify bundled application database: %w", err)
	}
	if !equalCounts(counts, contents.manifest.TableCounts) {
		return fmt.Errorf("application table counts mismatch: manifest=%v actual=%v", contents.manifest.TableCounts, counts)
	}
	return nil
}

func equalCounts(left, right map[string]int) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}

func copyTree(source, destination string) error {
	return filepath.WalkDir(source, func(filename string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if filename == source {
			return nil
		}
		relative, err := filepath.Rel(source, filename)
		if err != nil {
			return err
		}
		target := filepath.Join(destination, relative)
		if entry.IsDir() {
			return os.Mkdir(target, 0o750)
		}
		if entry.Type()&os.ModeSymlink != 0 || !entry.Type().IsRegular() {
			return fmt.Errorf("unsupported staged entry %q", filename)
		}
		return copyRegularFile(filename, target)
	})
}

func copyRegularFile(source, destination string) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(output, input)
	syncErr := output.Sync()
	closeErr := output.Close()
	return errors.Join(copyErr, syncErr, closeErr)
}

func installBundleTargets(brokerStage, applicationStage, brokerTarget, applicationTarget string) error {
	brokerHold, err := unusedSibling(filepath.Dir(brokerTarget), ".warrenmq-broker-empty-*")
	if err != nil {
		return err
	}
	applicationHold, err := unusedSibling(filepath.Dir(applicationTarget), ".warrenmq-application-empty-*")
	if err != nil {
		return err
	}
	if err := os.Rename(brokerTarget, brokerHold); err != nil {
		return err
	}
	brokerHeld := true
	defer func() {
		if brokerHeld {
			_ = os.Rename(brokerHold, brokerTarget)
		}
	}()
	if err := os.Rename(applicationTarget, applicationHold); err != nil {
		return err
	}
	applicationHeld := true
	defer func() {
		if applicationHeld {
			_ = os.Rename(applicationHold, applicationTarget)
		}
	}()
	if err := os.Rename(brokerStage, brokerTarget); err != nil {
		return err
	}
	brokerInstalled := true
	rollbackBroker := func() {
		if brokerInstalled {
			_ = os.Rename(brokerTarget, brokerStage)
			brokerInstalled = false
		}
	}
	if err := os.Rename(applicationStage, applicationTarget); err != nil {
		rollbackBroker()
		return err
	}
	applicationInstalled := true
	rollbackApplication := func() {
		if applicationInstalled {
			_ = os.Rename(applicationTarget, applicationStage)
			applicationInstalled = false
		}
	}
	if err := errors.Join(syncDirectory(filepath.Dir(brokerTarget)), syncDirectory(filepath.Dir(applicationTarget))); err != nil {
		rollbackApplication()
		rollbackBroker()
		return err
	}
	brokerHeld = false
	applicationHeld = false
	brokerInstalled = false
	applicationInstalled = false
	_ = os.Remove(brokerHold)
	_ = os.Remove(applicationHold)
	return nil
}

func unusedSibling(parent, pattern string) (string, error) {
	directory, err := os.MkdirTemp(parent, pattern)
	if err != nil {
		return "", err
	}
	if err := os.Remove(directory); err != nil {
		return "", err
	}
	return directory, nil
}
