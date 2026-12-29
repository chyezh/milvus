package main

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (db *store) run(ctx context.Context, o options, plan *report) error {
	if o.command == "restore" {
		if err := db.planRestore(ctx, plan, o.backupFile); err != nil {
			return err
		}
	} else {
		snapshot, err := db.load(ctx, plan)
		if err != nil {
			return err
		}
		plan.plan(ctx, snapshot, o.cleanup)
	}
	if plan.Blockers != 0 {
		return merr.WrapErrDataIntegrityMsg("preflight failed with %d blocker(s)", plan.Blockers)
	}
	if o.command == "check" || o.dryRun {
		return nil
	}
	if o.command == "backup" {
		return db.backup(plan, o.backupFile)
	}
	if len(plan.Changes) == 0 {
		return nil
	}
	if o.command == "migrate" && !o.skipBackup {
		if o.backupFile == "" {
			o.backupFile = time.Now().UTC().Format("upgrade-backup-20060102T150405.000000000Z.json")
		}
		if err := db.backup(plan, o.backupFile); err != nil {
			return err
		}
	}
	var err error
	plan.Applied, err = db.commit(ctx, plan.Revision, plan.Changes)
	return err
}
