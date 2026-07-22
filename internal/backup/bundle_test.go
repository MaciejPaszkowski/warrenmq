package backup

import (
	"archive/tar"
	"compress/gzip"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/maciej/warrenmq/internal/storage"
	_ "modernc.org/sqlite"
)

func TestCreateVerifyAndRestoreBundle(t *testing.T) {
	root := t.TempDir()
	brokerData := createBundleBroker(t, root)
	applicationDB := createBundleApplication(t, root, applicationSchema)
	archive := filepath.Join(root, "system.tar.gz")
	if err := CreateBundle(brokerData, applicationDB, archive); err != nil {
		t.Fatal(err)
	}
	if err := VerifyBundle(archive); err != nil {
		t.Fatal(err)
	}
	brokerTarget := filepath.Join(root, "broker-restored")
	applicationTarget := filepath.Join(root, "application-restored")
	mustMkdir(t, brokerTarget)
	mustMkdir(t, applicationTarget)
	if err := RestoreBundle(archive, brokerTarget, applicationTarget); err != nil {
		t.Fatal(err)
	}
	store, err := storage.OpenReadOnly(brokerTarget)
	if err != nil {
		t.Fatal(err)
	}
	queues, loadErr := store.LoadQueues()
	closeErr := store.Close()
	if err := errors.Join(loadErr, closeErr); err != nil {
		t.Fatal(err)
	}
	if len(queues) != 1 || queues[0].Name != "tasks" {
		t.Fatalf("restored queues = %#v", queues)
	}
	counts, err := verifySQLite(filepath.Join(applicationTarget, applicationDatabaseName))
	if err != nil {
		t.Fatal(err)
	}
	if counts["task_submissions"] != 1 || counts["business_effects"] != 1 {
		t.Fatalf("restored counts = %#v", counts)
	}
}

func TestCreateBundleRejectsLiveBrokerAndBusySQLite(t *testing.T) {
	t.Run("live broker", func(t *testing.T) {
		root := t.TempDir()
		brokerData := filepath.Join(root, "broker")
		store, err := storage.Open(brokerData)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		if err := store.EnsureSchema(); err != nil {
			t.Fatal(err)
		}
		applicationDB := createBundleApplication(t, root, applicationSchema)
		err = CreateBundle(brokerData, applicationDB, filepath.Join(root, "backup.tar.gz"))
		if err == nil {
			t.Fatal("bundle backup of a live broker succeeded")
		}
	})

	t.Run("busy SQLite", func(t *testing.T) {
		root := t.TempDir()
		brokerData := createBundleBroker(t, root)
		applicationDB := createBundleApplication(t, root, applicationSchema)
		database, err := sql.Open("sqlite", applicationDB)
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()
		connection, err := database.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		if _, err := connection.ExecContext(t.Context(), "BEGIN EXCLUSIVE"); err != nil {
			t.Fatal(err)
		}
		defer connection.ExecContext(t.Context(), "ROLLBACK")
		err = CreateBundle(brokerData, applicationDB, filepath.Join(root, "backup.tar.gz"))
		if err == nil || !strings.Contains(err.Error(), "busy") {
			t.Fatalf("busy SQLite error = %v", err)
		}
	})
}

func TestBundleRejectsSchemaPathsSymlinksAndNonEmptyTargets(t *testing.T) {
	t.Run("application schema", func(t *testing.T) {
		root := t.TempDir()
		brokerData := createBundleBroker(t, root)
		applicationDB := createBundleApplication(t, root, applicationSchema+1)
		if err := CreateBundle(brokerData, applicationDB, filepath.Join(root, "backup.tar.gz")); err == nil {
			t.Fatal("bundle backup accepted an incompatible application schema")
		}
	})

	t.Run("relative paths", func(t *testing.T) {
		if err := CreateBundle("broker", "tasks.db", "backup.tar.gz"); err == nil {
			t.Fatal("bundle backup accepted relative paths")
		}
		if err := VerifyBundle("backup.tar.gz"); err == nil {
			t.Fatal("bundle verify accepted a relative path")
		}
		if err := RestoreBundle("backup.tar.gz", "broker", "application"); err == nil {
			t.Fatal("bundle restore accepted relative paths")
		}
	})

	t.Run("symlinks", func(t *testing.T) {
		root := t.TempDir()
		brokerData := createBundleBroker(t, root)
		applicationDB := createBundleApplication(t, root, applicationSchema)
		applicationLink := filepath.Join(root, "tasks-link.db")
		if err := os.Symlink(applicationDB, applicationLink); err != nil {
			t.Fatal(err)
		}
		if err := CreateBundle(brokerData, applicationLink, filepath.Join(root, "backup.tar.gz")); err == nil {
			t.Fatal("bundle backup accepted a symlink application database")
		}
		archive := filepath.Join(root, "valid.tar.gz")
		if err := CreateBundle(brokerData, applicationDB, archive); err != nil {
			t.Fatal(err)
		}
		archiveLink := filepath.Join(root, "archive-link.tar.gz")
		if err := os.Symlink(archive, archiveLink); err != nil {
			t.Fatal(err)
		}
		if err := VerifyBundle(archiveLink); err == nil {
			t.Fatal("bundle verify accepted a symlink archive")
		}
	})

	t.Run("non-empty target", func(t *testing.T) {
		root := t.TempDir()
		brokerData := createBundleBroker(t, root)
		applicationDB := createBundleApplication(t, root, applicationSchema)
		archive := filepath.Join(root, "valid.tar.gz")
		if err := CreateBundle(brokerData, applicationDB, archive); err != nil {
			t.Fatal(err)
		}
		brokerTarget := filepath.Join(root, "broker-target")
		applicationTarget := filepath.Join(root, "application-target")
		mustMkdir(t, brokerTarget)
		mustMkdir(t, applicationTarget)
		keep := filepath.Join(applicationTarget, "keep")
		if err := os.WriteFile(keep, []byte("unchanged"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := RestoreBundle(archive, brokerTarget, applicationTarget); err == nil {
			t.Fatal("bundle restore accepted a non-empty target")
		}
		contents, err := os.ReadFile(keep)
		if err != nil || string(contents) != "unchanged" {
			t.Fatalf("restore changed non-empty target: contents=%q err=%v", contents, err)
		}
		assertEmptyDirectory(t, brokerTarget)
	})
}

func TestBundleVerifyRejectsCorruptChecksumAndMissingComponentAtomically(t *testing.T) {
	root := t.TempDir()
	brokerData := createBundleBroker(t, root)
	applicationDB := createBundleApplication(t, root, applicationSchema)
	archive := filepath.Join(root, "valid.tar.gz")
	if err := CreateBundle(brokerData, applicationDB, archive); err != nil {
		t.Fatal(err)
	}

	corrupt := filepath.Join(root, "corrupt.tar.gz")
	rewriteBundleArchive(t, archive, corrupt, func(name string, contents []byte) ([]byte, bool) {
		if name == systemArchiveRoot+"/application/"+applicationDatabaseName {
			contents = append([]byte(nil), contents...)
			contents[len(contents)/2] ^= 0xff
		}
		return contents, true
	})
	if err := VerifyBundle(corrupt); err == nil {
		t.Fatal("bundle verify accepted a corrupt component")
	}

	missing := filepath.Join(root, "missing.tar.gz")
	rewriteBundleArchive(t, archive, missing, func(name string, contents []byte) ([]byte, bool) {
		return contents, name != systemArchiveRoot+"/application/"+applicationDatabaseName
	})
	if err := VerifyBundle(missing); err == nil {
		t.Fatal("bundle verify accepted a missing component")
	}
	brokerTarget := filepath.Join(root, "broker-target")
	applicationTarget := filepath.Join(root, "application-target")
	mustMkdir(t, brokerTarget)
	mustMkdir(t, applicationTarget)
	if err := RestoreBundle(missing, brokerTarget, applicationTarget); err == nil {
		t.Fatal("bundle restore accepted a missing component")
	}
	assertEmptyDirectory(t, brokerTarget)
	assertEmptyDirectory(t, applicationTarget)
}

func createBundleBroker(t *testing.T, root string) string {
	t.Helper()
	brokerData := filepath.Join(root, "broker")
	store, err := storage.Open(brokerData)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveQueue(&storage.QueueRecord{Name: "tasks", Durable: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return brokerData
}

func createBundleApplication(t *testing.T, root string, schemaVersion int) string {
	t.Helper()
	filename := filepath.Join(root, "tasks.db")
	database, err := sql.Open("sqlite", filename)
	if err != nil {
		t.Fatal(err)
	}
	statements := []string{
		`PRAGMA journal_mode = WAL`,
		`CREATE TABLE task_submissions (
			task_id TEXT PRIMARY KEY, payload_json TEXT, payload_hash TEXT NOT NULL,
			status TEXT NOT NULL, publish_attempts INTEGER NOT NULL DEFAULT 0,
			execution_attempts INTEGER NOT NULL DEFAULT 0, next_publish_at REAL NOT NULL DEFAULT 0,
			lease_until REAL, last_error TEXT, result_json TEXT, error_json TEXT,
			created_at REAL NOT NULL, updated_at REAL NOT NULL
		)`,
		`CREATE TABLE task_executions (
			task_id TEXT PRIMARY KEY, status TEXT NOT NULL, result TEXT,
			updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, payload_hash TEXT,
			error TEXT, attempts INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE business_effects (
			task_id TEXT PRIMARY KEY, value TEXT NOT NULL,
			created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE TABLE task_failures (
			task_id TEXT PRIMARY KEY, kind TEXT NOT NULL, detail TEXT NOT NULL,
			message_body BLOB, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`,
		`INSERT INTO task_submissions(task_id, payload_hash, status, created_at, updated_at)
		 VALUES ('completed', 'hash', 'succeeded', 1, 1)`,
		`INSERT INTO task_executions(task_id, status, result) VALUES ('completed', 'succeeded', '{}')`,
		`INSERT INTO business_effects(task_id, value) VALUES ('completed', 'value')`,
		`PRAGMA user_version = ` + strconv.Itoa(schemaVersion),
	}
	for _, statement := range statements {
		if _, err := database.Exec(statement); err != nil {
			database.Close()
			t.Fatal(err)
		}
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	return filename
}

func rewriteBundleArchive(t *testing.T, source, destination string, transform func(string, []byte) ([]byte, bool)) {
	t.Helper()
	input, err := os.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	gzipReader, err := gzip.NewReader(input)
	if err != nil {
		t.Fatal(err)
	}
	defer gzipReader.Close()
	reader := tar.NewReader(gzipReader)
	output, err := os.Create(destination)
	if err != nil {
		t.Fatal(err)
	}
	gzipWriter := gzip.NewWriter(output)
	writer := tar.NewWriter(gzipWriter)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		contents, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}
		contents, keep := transform(header.Name, contents)
		if !keep {
			continue
		}
		copyHeader := *header
		copyHeader.Size = int64(len(contents))
		if err := writer.WriteHeader(&copyHeader); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(contents); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(writer.Close(), gzipWriter.Close(), output.Close()); err != nil {
		t.Fatal(err)
	}
}

func mustMkdir(t *testing.T, directory string) {
	t.Helper()
	if err := os.Mkdir(directory, 0o750); err != nil {
		t.Fatal(err)
	}
}

func assertEmptyDirectory(t *testing.T, directory string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("directory %q is not empty: %#v", directory, entries)
	}
}
