package main

import (
	"context"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type entry struct {
	key      string
	value    []byte
	revision int64
}

type store struct {
	client     *clientv3.Client
	root, meta string
	timeout    time.Duration
}

const (
	pageSize  = 256
	maxTxnOps = 64
	// Leave room for the protobuf envelope and comparisons in etcd's
	// default 1.5 MiB request budget. A single large record runs alone.
	targetTxnBytes = 1 << 20
)

// scan pins all pages and prefixes to the revision of the first response.
// A compacted snapshot must be retried from the beginning.
func (s *store) scan(ctx context.Context, prefix string, revision *int64, visit func(entry)) error {
	if !strings.HasPrefix(prefix, s.root+"/") {
		return merr.WrapErrParameterInvalidMsg("scan outside root %q", s.root)
	}
	end := clientv3.GetPrefixRangeEnd(prefix)
	for start := prefix; ; {
		request, cancel := context.WithTimeout(ctx, s.timeout)
		resp, err := s.client.Get(request, start, clientv3.WithRange(end), clientv3.WithLimit(pageSize), clientv3.WithRev(*revision))
		cancel()
		if err != nil {
			return merr.Wrapf(err, "scan %q at revision %d", prefix, *revision)
		}
		if *revision == 0 {
			*revision = resp.Header.Revision
		}
		for _, kv := range resp.Kvs {
			visit(entry{key: string(kv.Key), value: kv.Value, revision: kv.ModRevision})
		}
		if !resp.More {
			return nil
		}
		start = string(resp.Kvs[len(resp.Kvs)-1].Key) + "\x00"
	}
}

// commit returns the number of acknowledged changes even on failure. A
// timed-out transaction may have committed. A fresh preflight resolves it.
func (s *store) commit(ctx context.Context, revision int64, changes []mutation) (int, error) {
	// Reject an invalid plan before touching even the first batch.
	for _, change := range changes {
		if !writableKey(s.meta, change.Key) || (change.Action != putAction && change.Action != deleteAction) {
			return 0, merr.WrapErrParameterInvalidMsg("refusing to modify %q", change.Key)
		}
	}
	applied := 0
	for applied < len(changes) {
		// A new node after the offline check must abort the same transaction.
		checks := []clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(s.meta+"/session/"), "<", revision+1).WithPrefix()}
		var ops []clientv3.Op
		size := 0
		for _, change := range changes[applied:] {
			size += 2*len(change.Key) + len(change.value) + 128
			if len(checks) == maxTxnOps || (len(ops) > 0 && size > targetTxnBytes) {
				break
			}
			check := clientv3.Compare(clientv3.ModRevision(change.Key), "=", change.before.revision)
			if change.Action == putAction && strings.HasPrefix(change.Key, s.meta+"/"+loadConfigPrefix+"/") {
				// A concurrent version other than /1 is also a conflict.
				versions := strings.TrimSuffix(change.Key, "1")
				check = clientv3.Compare(clientv3.ModRevision(versions), "=", 0).WithPrefix()
			}
			checks = append(checks, check)
			if change.Action == deleteAction {
				ops = append(ops, clientv3.OpDelete(change.Key))
			} else {
				ops = append(ops, clientv3.OpPut(change.Key, string(change.value)))
			}
		}
		request, cancel := context.WithTimeout(ctx, s.timeout)
		resp, err := s.client.Txn(request).If(checks...).Then(ops...).Commit()
		cancel()
		if err != nil {
			return applied, merr.Wrapf(err, "commit batch starting at %q", changes[applied].Key)
		}
		if !resp.Succeeded {
			return applied, merr.WrapErrServiceUnavailableMsg("CAS failed for batch starting at %q, session or metadata changed since revision %d. Check shutdown and rescan", changes[applied].Key, revision)
		}
		applied += len(ops)
	}
	return applied, nil
}
