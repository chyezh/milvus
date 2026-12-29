package main

import (
	"crypto/tls"
	"crypto/x509"
	"flag"
	"io"
	"os"
	"path"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"gopkg.in/yaml.v3"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type options struct {
	command, format             string
	client                      clientv3.Config
	root, meta                  string
	timeout                     time.Duration
	backupFile                  string
	dryRun, cleanup, skipBackup bool
}

type endpoints []string

func (e *endpoints) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		*e = strings.Split(node.Value, ",")
		return nil
	}
	return node.Decode((*[]string)(e))
}

type tlsOptions struct {
	Enabled    bool   `yaml:"enabled"`
	Cert       string `yaml:"tlsCert"`
	Key        string `yaml:"tlsKey"`
	CA         string `yaml:"tlsCACert"`
	MinVersion string `yaml:"tlsMinVersion"`
}

type etcdOptions struct {
	Endpoints      endpoints `yaml:"endpoints"`
	Root           string    `yaml:"rootPath"`
	Meta           string    `yaml:"metaSubPath"`
	RequestTimeout int64     `yaml:"requestTimeout"`
	DialTimeout    int64     `yaml:"dialTimeout"`
	Auth           struct {
		Enabled  bool   `yaml:"enabled"`
		User     string `yaml:"userName"`
		Password string `yaml:"password"`
	} `yaml:"auth"`
	TLS tlsOptions `yaml:"ssl"`
}

func readConfig(filename string) (etcdOptions, error) {
	var doc struct {
		Etcd etcdOptions `yaml:"etcd"`
	}
	doc.Etcd.Meta = "meta"
	doc.Etcd.RequestTimeout, doc.Etcd.DialTimeout = 10000, 5000
	if filename != "" {
		data, err := os.ReadFile(filename)
		if err != nil {
			return etcdOptions{}, err
		}
		if err := yaml.Unmarshal(data, &doc); err != nil {
			return etcdOptions{}, merr.Wrap(err, "read milvus.yaml")
		}
	}
	if !doc.Etcd.Auth.Enabled {
		doc.Etcd.Auth.User, doc.Etcd.Auth.Password = "", ""
	}
	if !doc.Etcd.TLS.Enabled {
		doc.Etcd.TLS = tlsOptions{}
	}
	return doc.Etcd, nil
}

func (t tlsOptions) config() (*tls.Config, error) {
	if !t.Enabled && t.Cert == "" && t.Key == "" && t.CA == "" {
		return nil, nil
	}
	version := map[string]uint16{
		"": tls.VersionTLS12, "1.0": tls.VersionTLS10, "1.1": tls.VersionTLS11, "1.2": tls.VersionTLS12, "1.3": tls.VersionTLS13,
	}[t.MinVersion]
	if version == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("unknown etcd.ssl.tlsMinVersion %q", t.MinVersion)
	}
	cfg := &tls.Config{MinVersion: version}
	if t.Cert != "" || t.Key != "" {
		pair, err := tls.LoadX509KeyPair(t.Cert, t.Key)
		if err != nil {
			return nil, merr.Wrap(err, "load etcd client certificate and key")
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	if t.CA != "" {
		ca, err := os.ReadFile(t.CA)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(ca) {
			return nil, merr.WrapErrParameterInvalidMsg("invalid etcd CA certificate")
		}
	}
	return cfg, nil
}

func parseOptions(args []string, stderr io.Writer) (options, error) {
	var o options
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
		return o, flag.ErrHelp
	}
	o.command = args[0]
	fs := flag.NewFlagSet(o.command, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var filename string
	fs.StringVar(&filename, "config", "", "read etcd settings from milvus.yaml (explicit flags override)")
	fs.StringVar(&o.format, "output-format", "text", "report format (text or json)")
	switch o.command {
	case "check":
	case "backup":
		fs.StringVar(&o.backupFile, "output", "", "new local snapshot file (required)")
	case "migrate":
		fs.BoolVar(&o.skipBackup, "skip-backup", false, "use a previously saved backup at your own risk")
		fallthrough
	case "restore":
		fs.BoolVar(&o.dryRun, "dry-run", false, "only preview, do not write etcd or files")
		fs.StringVar(&o.backupFile, "backup-file", "", "snapshot path (required for restore, auto-generated for migrate)")
	default:
		return o, merr.WrapErrParameterInvalidMsg("unknown command %q", o.command)
	}
	if o.command != "restore" {
		fs.BoolVar(&o.cleanup, "cleanup-legacy", false, "include deletion of legacy QueryCoord load, replica and target rows")
	}
	var flags etcdOptions
	var addresses string
	fs.StringVar(&addresses, "endpoints", "", "comma-separated etcd endpoints")
	fs.StringVar(&flags.Root, "root-path", "", "Milvus etcd rootPath")
	fs.StringVar(&flags.Meta, "meta-sub-path", "meta", "Milvus etcd metaSubPath")
	fs.StringVar(&flags.Auth.User, "auth-user", "", "etcd username")
	fs.StringVar(&flags.Auth.Password, "auth-password", "", "etcd password")
	fs.StringVar(&flags.TLS.Cert, "tls-cert", "", "TLS client certificate")
	fs.StringVar(&flags.TLS.Key, "tls-key", "", "TLS client key")
	fs.StringVar(&flags.TLS.CA, "tls-ca", "", "TLS CA certificate")
	fs.DurationVar(&o.timeout, "timeout", 10*time.Second, "per-request and dial timeout")
	if err := fs.Parse(args[1:]); err != nil {
		return o, err
	}
	if fs.NArg() != 0 || (o.format != "text" && o.format != "json") {
		return o, merr.WrapErrParameterInvalidMsg("unexpected positional arguments or invalid --output-format")
	}
	if (o.command == "backup" || o.command == "restore") && o.backupFile == "" {
		return o, merr.WrapErrParameterInvalidMsg("snapshot path required for %s", o.command)
	}
	if o.skipBackup && o.backupFile != "" {
		return o, merr.WrapErrParameterInvalidMsg("--skip-backup and --backup-file are mutually exclusive")
	}
	cfg, err := readConfig(filename)
	if err != nil {
		return o, err
	}
	explicit := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	if explicit["endpoints"] {
		cfg.Endpoints = strings.Split(addresses, ",")
	}
	for name, pair := range map[string][2]*string{
		"root-path": {&cfg.Root, &flags.Root}, "meta-sub-path": {&cfg.Meta, &flags.Meta},
		"auth-user": {&cfg.Auth.User, &flags.Auth.User}, "auth-password": {&cfg.Auth.Password, &flags.Auth.Password},
		"tls-cert": {&cfg.TLS.Cert, &flags.TLS.Cert}, "tls-key": {&cfg.TLS.Key, &flags.TLS.Key}, "tls-ca": {&cfg.TLS.CA, &flags.TLS.CA},
	} {
		if explicit[name] {
			*pair[0] = *pair[1]
		}
	}
	if !explicit["timeout"] {
		o.timeout = time.Duration(cfg.RequestTimeout) * time.Millisecond
		o.client.DialTimeout = time.Duration(cfg.DialTimeout) * time.Millisecond
	} else {
		o.client.DialTimeout = o.timeout
	}
	err = o.connectOptions(cfg)
	return o, err
}

func (o *options) connectOptions(cfg etcdOptions) error {
	if len(cfg.Endpoints) == 0 || o.timeout <= 0 || o.client.DialTimeout <= 0 {
		return merr.WrapErrParameterInvalidMsg("provide --endpoints and positive timeouts")
	}
	for _, address := range cfg.Endpoints {
		address = strings.TrimSpace(address)
		if address == "" || strings.Contains(address, "@") {
			return merr.WrapErrParameterInvalidMsg("provide nonempty endpoints without credentials")
		}
		o.client.Endpoints = append(o.client.Endpoints, address)
	}
	root, meta := strings.TrimRight(cfg.Root, "/"), strings.TrimRight(cfg.Meta, "/")
	for _, p := range []string{root, meta} {
		if p == "" || p == "." || p == ".." || strings.HasPrefix(p, "../") || path.Clean(p) != p || strings.TrimSpace(p) != p || strings.ContainsRune(p, 0) {
			return merr.WrapErrParameterInvalidMsg("provide canonical --root-path and --meta-sub-path")
		}
	}
	if path.IsAbs(meta) {
		return merr.WrapErrParameterInvalidMsg("meta subpath must be relative")
	}
	o.root, o.meta = root, root+"/"+meta
	if cfg.Auth.User == "" && (cfg.Auth.Enabled || cfg.Auth.Password != "") {
		return merr.WrapErrParameterInvalidMsg("etcd authentication requires a username")
	}
	o.client.Username, o.client.Password = cfg.Auth.User, cfg.Auth.Password
	tlsConfig, err := cfg.TLS.config()
	o.client.TLS = tlsConfig
	return err
}
