package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestRunnerBlocksUnsafeWrites(t *testing.T) {
	db := testStore(t)
	seedCatalog(t, db)
	ctx := t.Context()
	filename := filepath.Join(t.TempDir(), "rollback.json")
	put(t, db, testMeta+"/session/streamingnode-2", []byte("{}"))
	before := dump(t, db)
	for _, command := range []string{"check", "migrate", "restore"} {
		var flags []string
		if command != "check" {
			flags = []string{"--backup-file", filename}
		}
		report := runCLI(t, db, 1, command, flags...)
		require.True(t, hasFinding(&report, "online_session"))
		require.Zero(t, report.Applied)
	}
	require.NoFileExists(t, filename)
	require.Equal(t, before, dump(t, db))
	_, err := db.client.Delete(ctx, testMeta+"/session/streamingnode-2")
	require.NoError(t, err)
	put(t, db, testMeta+"/coord/load_info/10/2", encoded(t, &viewpb.CollectionLoadConfig{CollectionID: 10, Version: 2}))
	before = dump(t, db)
	conflict := runCLI(t, db, 1, "migrate", "--cleanup-legacy", "--backup-file", filename)
	require.True(t, hasFinding(&conflict, "load_conflict"))
	require.NoFileExists(t, filename)
	require.Equal(t, before, dump(t, db))
	_, err = db.client.Delete(ctx, testMeta+"/coord/load_info/10/2")
	require.NoError(t, err)

	t.Chdir(t.TempDir())
	auto := runCLI(t, db, 0, "migrate")
	require.True(t, strings.HasPrefix(auto.BackupFile, "upgrade-backup-"))
	require.FileExists(t, auto.BackupFile)
	b, err := db.readBackup(auto.BackupFile)
	require.NoError(t, err)
	b.Entries[1].Value = []byte("bad")
	require.NoError(t, writeBackup(filename, b))
	after := dump(t, db)
	for _, extra := range [][]string{nil, {"--dry-run"}} {
		result := runCLI(t, db, 1, "restore", append([]string{"--backup-file", filename}, extra...)...)
		require.Zero(t, result.Applied)
		require.Empty(t, result.Changes)
	}
	require.Equal(t, after, dump(t, db))
	// Restore should not be gated by damaged migrated records.
	put(t, db, testMeta+"/coord/load_info/10/1", []byte("bad"))
	result := runCLI(t, db, 0, "restore", "--backup-file", auto.BackupFile)
	require.Equal(t, 3, result.Applied)
	ctxCanceled, cancel := context.WithCancel(ctx)
	cancel()
	require.Error(t, db.run(ctxCanceled, options{command: "check"}, newReport("check", testMeta, false)))
	require.Error(t, db.planRestore(ctxCanceled, newReport("restore", testMeta, false), auto.BackupFile))
}

func TestCLITextAndUsage(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		args []string
		code int
	}{
		{nil, 0},
		{[]string{"-h"}, 0},
		{[]string{"check", "--help"}, 0},
		{[]string{"not-a-command"}, 2},
		{[]string{"check", "--dry-run"}, 2},
		{[]string{"restore", "--cleanup-legacy"}, 2},
		{[]string{"backup"}, 2},
		{[]string{"migrate", "--skip-backup", "--backup-file", "out"}, 2},
		{[]string{"check", "extra"}, 2},
		{[]string{"check", "--output-format", "csv"}, 2},
	} {
		var stderr bytes.Buffer
		require.Equal(t, tc.code, execute(ctx, tc.args, io.Discard, &stderr))
		require.NotEmpty(t, stderr.String())
	}

	db := testStore(t)
	seedCatalog(t, db)
	dir := t.TempDir()
	configPath := filepath.Join(dir, "milvus.yaml")
	cfg := fmt.Sprintf("etcd:\n  endpoints: %s\n  rootPath: %s\n  metaSubPath: metadata\n", db.client.Endpoints()[0], testRoot)
	require.NoError(t, os.WriteFile(configPath, []byte(cfg), 0o600))
	var stdout, stderr bytes.Buffer
	require.Zero(t, execute(ctx, []string{"backup", "--config", configPath, "--output", filepath.Join(dir, "first.json")}, &stdout, &stderr), stderr.String())
	for _, part := range []string{"Backup ", "changes=3 applied=0", "[Warning]", "[ ]", "Put " + testMeta + "/coord/load_info/10/1", "3.0.8", "datacoordimportenableimportv3", "<absent>"} {
		require.Contains(t, stdout.String(), part)
	}
	require.NotContains(t, stdout.String(), "private")
	closed, err := os.CreateTemp(dir, "closed")
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	require.Equal(t, 1, execute(ctx, []string{"check", "--config", configPath}, closed, &stderr))
}

func TestMultiBatchCleanupAndRestore(t *testing.T) {
	db := testStore(t)
	seedCatalog(t, db)
	// Leave enough stale collection rows to interrupt in the delete phase.
	for i := int64(1000); i < 1080; i++ {
		load := loadedCollection().load
		load.CollectionID = i
		put(t, db, testMeta+"/querycoord-collection-loadinfo/"+idPath(i), encoded(t, load))
	}
	before := dump(t, db)
	filename := filepath.Join(t.TempDir(), "all.json")
	r := newReport("migrate", testMeta, false)
	s, err := db.load(t.Context(), r)
	require.NoError(t, err)
	r.plan(t.Context(), s, true)
	require.Zero(t, r.Blockers)
	require.Len(t, r.Changes, 88)
	require.NoError(t, db.backup(r, filename))
	n, err := db.commit(t.Context(), r.Revision, r.Changes[:maxTxnOps])
	require.NoError(t, err)
	require.Equal(t, maxTxnOps, n)
	resumed := runCLI(t, db, 0, "migrate", "--skip-backup", "--cleanup-legacy")
	require.Equal(t, len(r.Changes)-n, resumed.Applied)
	require.Empty(t, runCLI(t, db, 0, "check", "--cleanup-legacy").Changes)
	restored := runCLI(t, db, 0, "restore", "--backup-file", filename)
	require.Equal(t, len(r.Changes), restored.Applied)
	require.Equal(t, before, dump(t, db))
	raw, err := os.ReadFile(filename)
	require.NoError(t, err)
	require.True(t, json.Valid(raw))
}
