package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Only complete, canonical catalog keys may be mutated, even on restore.
// Never trust the path or operation in a user-supplied backup.
func writableKey(meta, key string) bool {
	relative, ok := strings.CutPrefix(key, meta+"/")
	if !ok {
		return false
	}
	for prefix, count := range map[string]int{
		segmentPrefix: 3, loadConfigPrefix: 2, collectionLoadPrefix: 1,
		partitionLoadPrefix: 2, replicaPrefix: 2, oldReplicaPrefix: 1, targetPrefix: 1,
	} {
		suffix, match := strings.CutPrefix(relative, prefix+"/")
		if !match {
			continue
		}
		ids := strings.Split(suffix, "/")
		if len(ids) != count || (prefix == loadConfigPrefix && ids[1] != "1") {
			return false
		}
		for _, part := range ids {
			id, err := strconv.ParseInt(part, 10, 64)
			if err != nil || id <= 0 || strconv.FormatInt(id, 10) != part {
				return false
			}
		}
		return true
	}
	return false
}

type backupEntry struct {
	Key         string `json:"key"`
	Existed     bool   `json:"existed"`
	Value       []byte `json:"value_base64"`
	ModRevision int64  `json:"mod_revision"`
	SHA256      string `json:"sha256"`
}

type backupFile struct {
	SchemaVersion int            `json:"schema_version"`
	CreatedAt     time.Time      `json:"created_at"`
	Root          string         `json:"root_path"`
	Meta          string         `json:"meta_root_path"`
	Endpoints     []string       `json:"endpoints"`
	Revision      int64          `json:"revision"`
	Summary       map[string]int `json:"cluster_summary"`
	Entries       []backupEntry  `json:"entries"`
	SHA256        string         `json:"sha256,omitempty"`
}

func digest(raw []byte) string {
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:])
}

// Cover the keys, existence bits, ordering and metadata as well as the
// individual raw values. The digest itself is omitted from this encoding.
func (b backupFile) checksum() (string, error) {
	b.SHA256 = ""
	data, err := json.Marshal(b)
	return digest(data), err
}

func (db *store) backup(plan *report, filename string) error {
	b := backupFile{
		SchemaVersion: 1, CreatedAt: time.Now().UTC(), Root: db.root, Meta: db.meta,
		Endpoints: db.client.Endpoints(), Revision: plan.Revision, Summary: plan.Summary,
		Entries: make([]backupEntry, 0, len(plan.Changes)),
	}
	for _, change := range plan.Changes {
		kv := change.before
		raw := kv.value
		if raw == nil {
			raw = []byte{}
		}
		b.Entries = append(b.Entries, backupEntry{
			Key: change.Key, Existed: kv.revision != 0, Value: raw, ModRevision: kv.revision, SHA256: digest(raw),
		})
	}
	checksum, err := b.checksum()
	if err != nil {
		return err
	}
	b.SHA256 = checksum
	if err := writeBackup(filename, &b); err != nil {
		return merr.Wrap(err, "persist backup")
	}
	saved, err := db.readBackup(filename)
	if err != nil {
		return err
	}
	if saved.SHA256 != checksum {
		return merr.WrapErrDataIntegrityMsg("backup changed during verification")
	}
	plan.BackupFile = filename
	return nil
}

// Publish a complete file without overwriting a previous rollback point.
func writeBackup(filename string, b *backupFile) error {
	dir := filepath.Dir(filename)
	tmp, err := os.CreateTemp(dir, ".upgrade-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	err = json.NewEncoder(tmp).Encode(b)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Link(tmp.Name(), filename); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}

func (db *store) readBackup(filename string) (*backupFile, error) {
	raw, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	var b backupFile
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, merr.Wrap(err, "decode backup")
	}
	if b.SchemaVersion != 1 || b.Root != db.root || b.Meta != db.meta || b.Revision <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("incompatible backup version or root for %q", db.meta)
	}
	checksum, err := b.checksum()
	if err != nil || checksum != b.SHA256 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid backup SHA256")
	}
	seen := make(map[string]bool, len(b.Entries))
	for _, rec := range b.Entries {
		// The only keys this migration creates are v1 load configs. In
		// particular, a rollback must never delete a segment or legacy row.
		created := strings.HasPrefix(rec.Key, db.meta+"/"+loadConfigPrefix+"/")
		if seen[rec.Key] || !writableKey(db.meta, rec.Key) || rec.ModRevision < 0 || rec.ModRevision > b.Revision ||
			rec.Existed == created || rec.Existed != (rec.ModRevision > 0) || (!rec.Existed && len(rec.Value) != 0) || digest(rec.Value) != rec.SHA256 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid backup entry or SHA256 for %q", rec.Key)
		}
		seen[rec.Key] = true
	}
	return &b, nil
}

func (db *store) planRestore(ctx context.Context, plan *report, filename string) error {
	var version string
	if err := db.scanSessions(ctx, plan, &version); err != nil || plan.Blockers != 0 {
		return err
	}
	b, err := db.readBackup(filename)
	if err != nil {
		return err
	}
	plan.BackupFile = filename
	// Compare against the revision observed now, not the pre-migration
	// revision in the backup. Never require migrated values to be decodable.
	for _, rec := range b.Entries {
		action := deleteAction
		if rec.Existed {
			action = putAction
		}
		plan.Changes = append(plan.Changes, mutation{Key: rec.Key, Action: action, Reason: "restore original metadata", value: rec.Value})
	}
	for start := 0; start < len(plan.Changes); start += maxTxnOps {
		batch := plan.Changes[start:min(start+maxTxnOps, len(plan.Changes))]
		ops := make([]clientv3.Op, len(batch))
		for i, m := range batch {
			ops[i] = clientv3.OpGet(m.Key, clientv3.WithRev(plan.Revision), clientv3.WithKeysOnly())
		}
		request, cancel := context.WithTimeout(ctx, db.timeout)
		resp, err := db.client.Txn(request).Then(ops...).Commit()
		cancel()
		if err != nil {
			return merr.Wrap(err, "read restore revisions")
		}
		for i, result := range resp.Responses {
			if kvs := result.GetResponseRange().Kvs; len(kvs) != 0 {
				batch[i].before.revision = kvs[0].ModRevision
			}
		}
	}
	return nil
}
