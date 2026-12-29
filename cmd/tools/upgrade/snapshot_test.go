package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func runCLI(t *testing.T, db *store, wantCode int, command string, args ...string) report {
	t.Helper()
	flags := []string{command, "--endpoints", db.client.Endpoints()[0], "--root-path", db.root, "--meta-sub-path", "metadata", "--output-format", "json"}
	var stdout, stderr bytes.Buffer
	code := execute(t.Context(), append(flags, args...), &stdout, &stderr)
	require.Equal(t, wantCode, code, "%s %s", stdout.String(), stderr.String())
	if wantCode != 0 {
		require.NotEmpty(t, stderr.String())
	}
	var result report
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &result), stdout.String())
	require.Equal(t, command, result.Command)
	require.NotContains(t, stdout.String(), "private")
	require.NotContains(t, stdout.String(), "value_base64")
	return result
}

func TestMigrationAndExactRollback(t *testing.T) {
	db := testStore(t)
	seedCatalog(t, db)
	before := dump(t, db)
	dir := t.TempDir()
	standalone := filepath.Join(dir, "standalone.json")
	automatic := filepath.Join(dir, "automatic.json")

	check := runCLI(t, db, 0, "check")
	require.Len(t, check.Changes, 3)
	require.Zero(t, check.Applied)
	dry := runCLI(t, db, 0, "migrate", "--dry-run", "--backup-file", automatic)
	require.True(t, dry.DryRun)
	require.Equal(t, check.Changes, dry.Changes)
	require.NoFileExists(t, automatic)
	saved := runCLI(t, db, 0, "backup", "--output", standalone)
	require.Equal(t, standalone, saved.BackupFile)
	require.Equal(t, before, dump(t, db))
	b, err := db.readBackup(standalone)
	require.NoError(t, err)
	require.Equal(t, check.Summary, b.Summary)
	require.Equal(t, check.Revision, b.Revision)
	require.Equal(t, db.client.Endpoints(), b.Endpoints)
	require.Len(t, b.Entries, 3)
	for _, rec := range b.Entries {
		original, existed := before[rec.Key]
		require.Equal(t, existed, rec.Existed)
		require.Equal(t, original, string(rec.Value))
		require.Equal(t, existed, rec.ModRevision > 0)
		require.Equal(t, digest(rec.Value), rec.SHA256)
	}
	stat, err := os.Stat(standalone)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), stat.Mode().Perm())
	// An existing snapshot cannot be overwritten, even by migrate.
	refused := runCLI(t, db, 1, "migrate", "--backup-file", standalone)
	require.Zero(t, refused.Applied)
	require.Equal(t, before, dump(t, db))

	migrated := runCLI(t, db, 0, "migrate", "--backup-file", automatic)
	require.Equal(t, 3, migrated.Applied)
	require.Equal(t, automatic, migrated.BackupFile)
	after := dump(t, db)
	require.Len(t, after, len(before)+1)
	var cfg viewpb.CollectionLoadConfig
	require.NoError(t, proto.Unmarshal([]byte(after[testMeta+"/coord/load_info/10/1"]), &cfg))
	require.Equal(t, uint64(1), cfg.GetVersion())
	require.Equal(t, []int64{20}, cfg.GetPartitionIds())
	require.Len(t, cfg.GetReplicas(), 2)
	for path, want := range map[string]uint64{"10/20/300": 815, "11/100/301": 710} {
		key := testMeta + "/datacoord-meta/s/" + path
		var seg datapb.SegmentInfo
		require.NoError(t, proto.Unmarshal([]byte(after[key]), &seg))
		require.Equal(t, want, seg.GetTransformStartAfterTimetick())
		require.True(t, bytes.HasPrefix([]byte(after[key]), []byte(before[key])))
	}
	for key, original := range before {
		if key != testMeta+"/datacoord-meta/s/10/20/300" && key != testMeta+"/datacoord-meta/s/11/100/301" {
			require.Equal(t, original, after[key], key)
		}
	}
	require.Empty(t, runCLI(t, db, 0, "check").Changes)
	require.Empty(t, runCLI(t, db, 0, "migrate", "--backup-file", automatic).Changes)
	preview := runCLI(t, db, 0, "restore", "--backup-file", automatic, "--dry-run")
	require.Len(t, preview.Changes, 3)
	require.Equal(t, deleteAction, preview.Changes[0].Action)
	require.Zero(t, preview.Applied)
	require.Equal(t, after, dump(t, db))
	restored := runCLI(t, db, 0, "restore", "--backup-file", automatic)
	require.Equal(t, 3, restored.Applied)
	require.Equal(t, before, dump(t, db))

	// A separately saved snapshot can restore every legacy format, including
	// compressed target bytes, when --cleanup-legacy was requested.
	cleanup := filepath.Join(dir, "cleanup.json")
	saved = runCLI(t, db, 0, "backup", "--cleanup-legacy", "--output", cleanup)
	require.Len(t, saved.Changes, 8)
	migrated = runCLI(t, db, 0, "migrate", "--cleanup-legacy", "--skip-backup")
	require.Equal(t, saved.Changes, migrated.Changes)
	require.Equal(t, 8, migrated.Applied)
	require.Empty(t, migrated.BackupFile)
	after = dump(t, db)
	require.Equal(t, "preserve", after[testMeta+"/queryCoord-ResourceGroup/gpu"])
	for _, ch := range migrated.Changes[3:] {
		require.Equal(t, deleteAction, ch.Action)
		require.NotContains(t, after, ch.Key)
	}
	require.Empty(t, runCLI(t, db, 0, "migrate", "--cleanup-legacy").Changes)
	runCLI(t, db, 0, "restore", "--backup-file", cleanup)
	require.Equal(t, before, dump(t, db))
}

func TestBackupValidation(t *testing.T) {
	db := store{root: testRoot, meta: testMeta}
	key := testMeta + "/datacoord-meta/s/10/20/300"
	for _, path := range []string{
		"outside/metadata/datacoord-meta/s/10/20/300", testMeta + "/queryCoord-ResourceGroup/default",
		testMeta + "/coord/load_info/10/2", testMeta + "/coord/load_info/10/1/extra",
		testMeta + "/querycoord-replica/../55", testMeta + "/querycoord-replica/010/55", testMeta + "/session/version",
	} {
		require.False(t, writableKey(testMeta, path), path)
	}
	dir := t.TempDir()
	_, err := db.readBackup(filepath.Join(dir, "missing"))
	require.Error(t, err)
	require.Error(t, writeBackup(filepath.Join(dir, "missing", "backup"), &backupFile{}))
	bad := filepath.Join(dir, "bad.json")
	require.NoError(t, os.WriteFile(bad, []byte("{"), 0o600))
	_, err = db.readBackup(bad)
	require.ErrorContains(t, err, "decode backup")
	for _, tc := range []struct {
		name      string
		edit      func(*backupFile)
		recompute bool
	}{
		{"version", func(b *backupFile) { b.SchemaVersion = 10 }, false},
		{"root", func(b *backupFile) { b.Root = "another" }, false},
		{"meta", func(b *backupFile) { b.Meta += "/other" }, false},
		{"entries removed", func(b *backupFile) { b.Entries = nil }, false},
		{"existed tampered", func(b *backupFile) { b.Entries[0].Existed = false }, false},
		{"value tampered", func(b *backupFile) { b.Entries[0].Value[0] = 5 }, false},
		{"value digest", func(b *backupFile) { b.Entries[0].SHA256 = "changed" }, true},
		{"duplicate", func(b *backupFile) { b.Entries = append(b.Entries, b.Entries[0]) }, true},
		{"invalid mod revision", func(b *backupFile) { b.Entries[0].ModRevision = 23 }, true},
		{"wrong existence", func(b *backupFile) { b.Entries[0].Existed = false }, true},
		{"delete segment", func(b *backupFile) {
			b.Entries[0] = backupEntry{Key: key, Value: []byte{}, SHA256: digest(nil)}
		}, true},
		{"overwrite config", func(b *backupFile) {
			b.Entries[0].Key = testMeta + "/coord/load_info/10/1"
		}, true},
		{"out of scope", func(b *backupFile) { b.Entries[0].Key = testMeta + "/queryCoord-ResourceGroup/gpu" }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &backupFile{Root: testRoot, Meta: testMeta, Revision: 22, SchemaVersion: 1, CreatedAt: time.Now().UTC(), Entries: []backupEntry{
				{Key: key, Value: []byte{1, 2}, SHA256: digest([]byte{1, 2}), Existed: true, ModRevision: 21},
			}}
			var err error
			b.SHA256, err = b.checksum()
			require.NoError(t, err)
			tc.edit(b)
			if tc.recompute {
				b.SHA256, err = b.checksum()
				require.NoError(t, err)
			}
			file := filepath.Join(t.TempDir(), "invalid.json")
			require.NoError(t, writeBackup(file, b))
			_, err = db.readBackup(file)
			require.Error(t, err)
		})
	}
}
