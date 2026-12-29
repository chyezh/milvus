package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestConfigPrecedence(t *testing.T) {
	dir := t.TempDir()
	filename := filepath.Join(dir, "milvus.yaml")
	cfg := `etcd:
  endpoints: [host-1:2379, host-2:2379]
  rootPath: /tenant/cluster/
  metaSubPath: custom/meta/
  requestTimeout: 4500
  dialTimeout: 3200
  auth:
    enabled: true
    userName: operator
    password: yaml
  ssl:
    enabled: false
    tlsKey: ignored
    tlsCert: ignored
    tlsCACert: ignored
other: ignored
`
	require.NoError(t, os.WriteFile(filename, []byte(cfg), 0o600))
	o, err := parseOptions([]string{"check", "--config", filename}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "/tenant/cluster", o.root)
	require.Equal(t, "/tenant/cluster/custom/meta", o.meta)
	require.Equal(t, []string{"host-1:2379", "host-2:2379"}, o.client.Endpoints)
	require.Equal(t, 4500*time.Millisecond, o.timeout)
	require.Equal(t, 3200*time.Millisecond, o.client.DialTimeout)
	require.Equal(t, "operator", o.client.Username)
	require.Equal(t, "yaml", o.client.Password)
	require.Nil(t, o.client.TLS)
	o, err = parseOptions([]string{"migrate", "--timeout", "2s", "--config", filename, "--root-path", "override", "--endpoints", "x:1, y:2", "--meta-sub-path", "meta", "--auth-user", "cli", "--auth-password", "override"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 2*time.Second, o.timeout)
	require.Equal(t, o.timeout, o.client.DialTimeout)
	require.Equal(t, "override/meta", o.meta)
	require.Equal(t, "cli", o.client.Username)
	require.Equal(t, "override", o.client.Password)
	require.Equal(t, []string{"x:1", "y:2"}, o.client.Endpoints)
	require.NoError(t, os.WriteFile(filename, []byte("etcd:\n  endpoints: x:1,y:2\n  rootPath: cluster\n  auth:\n    enabled: false\n    userName: ignored\n    password: ignored\n"), 0o600))
	o, err = parseOptions([]string{"check", "--config", filename}, io.Discard)
	require.NoError(t, err)
	require.Empty(t, o.client.Username)
	require.Empty(t, o.client.Password)
	require.Equal(t, "cluster/meta", o.meta)
	require.Equal(t, []string{"x:1", "y:2"}, o.client.Endpoints)
}

func TestInvalidConfig(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "bad.yaml")
	require.NoError(t, os.WriteFile(file, []byte("etcd: ["), 0o600))
	for _, args := range [][]string{
		{"check"},
		{"check", "--config", file},
		{"check", "--config", file + "-missing"},
		{"check", "--endpoints", "host:2379"},
		{"check", "--endpoints", "host:2379", "--root-path", "../wrong"},
		{"check", "--endpoints", "host:2379", "--root-path", "/"},
		{"check", "--endpoints", "host:2379", "--root-path", "right", "--meta-sub-path", "/absolute"},
		{"check", "--endpoints", "host:2379", "--root-path", "right", "--meta-sub-path", "../other"},
		{"check", "--endpoints", "host:2379", "--root-path", "right", "--timeout", "0s"},
		{"check", "--endpoints", "host:2379", "--root-path", "right", "--auth-password", "password"},
		{"check", "--endpoints", "user:password@host:2379", "--root-path", "right"},
		{"check", "--endpoints", "host:2379,", "--root-path", "right"},
	} {
		_, err := parseOptions(args, io.Discard)
		require.Error(t, err, "%v", args)
	}
	for _, bad := range []tlsOptions{{Enabled: true, MinVersion: "2.0"}, {Cert: "missing"}, {CA: file}, {CA: file + "-missing"}} {
		_, err := bad.config()
		require.Error(t, err)
	}
}

func TestTLSConfig(t *testing.T) {
	server := httptest.NewTLSServer(nil)
	t.Cleanup(server.Close)
	cert := server.TLS.Certificates[0]
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	priv, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: priv}), 0o600))
	o, err := parseOptions([]string{"check", "--endpoints", "localhost:2379", "--root-path", "cluster", "--tls-ca", certPath, "--tls-cert", certPath, "--tls-key", keyPath}, io.Discard)
	require.NoError(t, err)
	require.Len(t, o.client.TLS.Certificates, 1)
	require.NotNil(t, o.client.TLS.RootCAs)
	require.Equal(t, uint16(tls.VersionTLS12), o.client.TLS.MinVersion)
	filename := filepath.Join(dir, "milvus.yaml")
	require.NoError(t, os.WriteFile(filename, []byte("etcd:\n  endpoints: localhost:2379\n  rootPath: cluster\n  ssl:\n    enabled: true\n    tlsMinVersion: 1.3\n    tlsCACert: "+certPath+"\n"), 0o600))
	o, err = parseOptions([]string{"check", "--config", filename}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, uint16(tls.VersionTLS13), o.client.TLS.MinVersion)
	require.NotNil(t, o.client.TLS.RootCAs)
}
