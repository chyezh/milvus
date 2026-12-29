# Milvus offline StorageV3 upgrade

`milvus-upgrade` prepares the etcd metadata of a stopped Milvus 3.0 StorageV3 cluster for master. It creates version 1 of `coord/load_info` for loaded collections and fills missing `SegmentInfo.transform_start_after_timetick` values for live collections, including unloaded ones and eligible compaction fallback segments. It leaves object storage and WAL data untouched.

## Build

This module has no local path `replace` directives, no `milvus/internal` imports, and no CGO dependencies. It can be copied out and built standalone from any directory, or built directly inside the Milvus checkout (with `GOWORK=off` if an enclosing `go.work` omits this module):

```sh
cd cmd/tools/upgrade
GOWORK=off CGO_ENABLED=0 go build -o /tmp/milvus-upgrade .
```

## Prepare and inspect

1. Stop client writes in 3.0. Finish flushes, imports, L0 delete compaction, background jobs, outstanding broadcasts and AlterWAL. Resolve any legacy namespace collections in 3.0.
2. Stop all Milvus nodes and wait for session leases to expire. Keep etcd reachable. Keep all Milvus processes and other metadata writers stopped throughout the operation.
3. Confirm the endpoints and root of the intended cluster. The commands below use the same Milvus YAML file throughout. Check the displayed metadata root, record counts, findings, planned keys and master startup checklist.

```sh
tool=/tmp/milvus-upgrade
config=/path/to/milvus.yaml
"$tool" check --config "$config" --output-format json
"$tool" migrate --config "$config" --dry-run
```

Alternatively supply `--endpoints host1:2379,host2:2379 --root-path by-dev --meta-sub-path meta`. The root and endpoints must be provided, and the metadata subpath defaults to `meta`. Explicit flags override YAML. Supported connection flags include `--auth-user`, `--auth-password`, `--tls-cert`, `--tls-key`, `--tls-ca` and `--timeout 10s`. Prefer a protected config file for credentials. The tool reads the `etcd` section directly, including `auth`, `ssl` and millisecond `requestTimeout` and `dialTimeout` values. Supply any deployment-specific environment overrides as flags.

`check` and both `--dry-run` modes perform no writes. A blocker stops migration before backup or writes. Exit status 0 indicates success, 1 indicates a failed check or operation, and 2 indicates invalid arguments or configuration. Reports go to stdout and diagnostics to stderr.

## Migrate

```sh
backup=/protected/path/upgrade-3.0.json
"$tool" migrate --config "$config" --backup-file "$backup"
"$tool" check --config "$config"
```

Use a new backup path on a local filesystem supporting hard links and directory sync. By default `migrate` generates a timestamped file in the current directory if there are changes. It syncs the file and directory and verifies the saved SHA256 digests before writing etcd. Protect the file as sensitive metadata.

- `backup --config "$config" --output "$backup"` exports the same planned keys separately. Use `migrate --skip-backup` only with a matching backup made against unchanged metadata.
- `--cleanup-legacy` includes deletion of the old QueryCoord collection loads, partition loads, replicas and targets. Use the same flag on `check`, `backup` and `migrate`. The default retains these rows. Resource groups, RootCoord records, index catalogs, streaming topology, WAL checkpoints and version gates are read-only.
- Each scan uses one etcd revision. Each write batch checks key revisions and session changes atomically. A later batch can fail after earlier batches committed. Keep the original backup, resolve the cause while offline and run `check` again. Rerunning `migrate` skips matching loads and nonzero cursors. New backups cover only the remaining changes.
- Confirm that a second `check` reports zero changes before starting master. Review the version gate audit, StorageV3 and Loon settings, cloud provider, PK index settings and segment index publication settings. Compaction fallback selection assumes the default master PK readiness policy.

## Roll back before starting master

```sh
"$tool" restore --config "$config" --backup-file "$backup" --dry-run
"$tool" restore --config "$config" --backup-file "$backup"
```

Use a trusted backup from this cluster. SHA256 detects corruption and the tool checks the root and key scope. A backup contains only the original values of the planned keys and absence markers for new keys. Restore puts the original bytes and deletes keys created by the migration. It cannot rewind etcd revision history, writes made by master, object storage or the WAL. Retain a separate full recovery point for a rollback after master has started. When using several incremental backups, apply them in reverse order and finish with the original backup.
