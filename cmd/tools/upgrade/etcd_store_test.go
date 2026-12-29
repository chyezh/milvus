package main

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/protobuf/proto"
)

const (
	testRoot = "upgrade-56131"
	testMeta = testRoot + "/metadata"
	testPC   = "upgrade-rootcoord-dml_0"
	testVC   = testPC + "_10v0"
)

func testStore(t *testing.T) *store {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	local := []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = local, local
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = local, local
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	server, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	t.Cleanup(server.Close)
	select {
	case <-server.Server.ReadyNotify():
	case <-time.After(20 * time.Second):
		t.Fatal("embedded etcd failed to start")
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{server.Clients[0].Addr().String()},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return &store{client: client, root: testRoot, meta: testMeta, timeout: 5 * time.Second}
}

func encoded(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	raw, err := proto.Marshal(msg)
	require.NoError(t, err)
	return raw
}

func put(t *testing.T, db *store, key string, value []byte) int64 {
	t.Helper()
	response, err := db.client.Put(t.Context(), key, string(value))
	require.NoError(t, err)
	return response.Header.Revision
}

func dump(t *testing.T, db *store) map[string]string {
	t.Helper()
	resp, err := db.client.Get(t.Context(), "", clientv3.WithPrefix())
	require.NoError(t, err)
	result := make(map[string]string)
	for _, kv := range resp.Kvs {
		result[string(kv.Key)] = string(kv.Value)
	}
	return result
}

func TestStoreRevisionAndCAS(t *testing.T) {
	db := testStore(t)
	ctx := t.Context()
	prefix := testMeta + "/" + collectionLoadPrefix + "/"
	for batch := 0; batch < 5; batch++ {
		var ops []clientv3.Op
		for i := 1; i <= 60; i++ {
			ops = append(ops, clientv3.OpPut(fmt.Sprintf("%s%d", prefix, 60*batch+i), "old"))
		}
		_, err := db.client.Txn(ctx).Then(ops...).Commit()
		require.NoError(t, err)
	}
	var rev int64
	var changes []mutation
	err := db.scan(ctx, prefix, &rev, func(e entry) {
		changes = append(changes, mutation{Key: e.key, Action: putAction, before: e, value: []byte("new")})
		if len(changes) == 1 {
			// This key sorts after the page boundary.
			put(t, db, prefix+"99", []byte("other writer"))
		}
	})
	require.NoError(t, err)
	require.Len(t, changes, 300)
	for _, ch := range changes {
		require.Equal(t, "old", string(ch.before.value))
	}
	n, err := db.commit(ctx, rev, changes)
	require.ErrorContains(t, err, "CAS failed")
	require.Greater(t, n, 0)
	require.Less(t, n, len(changes))
	data := dump(t, db)
	require.Equal(t, "other writer", data[prefix+"99"])
	require.Equal(t, "new", data[changes[n-1].Key])
	require.Equal(t, "old", data[changes[n].Key])
	require.NoError(t, db.scan(ctx, prefix+"99", &rev, func(e entry) { require.Equal(t, "old", string(e.value)) }))
	require.ErrorContains(t, db.scan(ctx, testRoot+"-sibling/", &rev, nil), "outside root")

	// A new session after preflight must also abort an otherwise valid batch.
	put(t, db, testMeta+"/session/proxy-1", []byte("{}"))
	n, err = db.commit(ctx, rev, changes[n:n+1])
	require.ErrorContains(t, err, "CAS failed")
	require.Zero(t, n)
	_, err = db.commit(ctx, rev, []mutation{{Key: testMeta + "/queryCoord-ResourceGroup/rg"}})
	require.ErrorContains(t, err, "refusing")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.Error(t, db.scan(canceled, prefix, &rev, nil))
	_, err = db.commit(canceled, rev, changes[:1])
	require.Error(t, err)
}

func TestStoreAbsentAndLargeRecords(t *testing.T) {
	db := testStore(t)
	ctx := t.Context()
	var rev int64
	require.NoError(t, db.scan(ctx, testMeta+"/session/", &rev, nil))
	a := mutation{Key: testMeta + "/" + loadConfigPrefix + "/10/1", Action: putAction, value: []byte(strings.Repeat("a", 800000))}
	b := mutation{Key: testMeta + "/" + loadConfigPrefix + "/11/1", Action: putAction, value: []byte(strings.Repeat("b", 800000))}
	n, err := db.commit(ctx, rev, []mutation{a, b})
	require.NoError(t, err)
	require.Equal(t, 2, n)
	resp, err := db.client.Get(ctx, testMeta+"/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 2)
	require.NotEqual(t, resp.Kvs[0].ModRevision, resp.Kvs[1].ModRevision)
	n, err = db.commit(ctx, rev, []mutation{a})
	require.ErrorContains(t, err, "CAS failed")
	require.Zero(t, n)
	newVersion := testMeta + "/" + loadConfigPrefix + "/12/2"
	put(t, db, newVersion, []byte("new version"))
	n, err = db.commit(ctx, rev, []mutation{{Key: testMeta + "/" + loadConfigPrefix + "/12/1", Action: putAction}})
	require.ErrorContains(t, err, "CAS failed")
	require.Zero(t, n)
	require.NotContains(t, dump(t, db), testMeta+"/"+loadConfigPrefix+"/12/1")
}
