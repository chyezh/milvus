// Command milvus-upgrade migrates offline Milvus 3.0 StorageV3 etcd metadata.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := execute(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	o, err := parseOptions(args, stderr)
	if err != nil {
		if err == flag.ErrHelp {
			if o.command == "" {
				fmt.Fprintln(stderr, "Usage: milvus-upgrade <check|backup|migrate|restore> [flags]\nRun milvus-upgrade <command> --help for options. Stop all Milvus nodes before migrating or restoring.")
			}
			return 0
		}
		fmt.Fprintln(stderr, err)
		return 2
	}
	client, err := clientv3.New(o.client)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer client.Close()
	db := store{client: client, root: o.root, meta: o.meta, timeout: o.timeout}
	plan := newReport(o.command, db.meta, o.dryRun)
	err = db.run(ctx, o, plan)
	outputErr := plan.render(stdout, o.format)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if outputErr != nil {
		fmt.Fprintln(stderr, outputErr)
		return 1
	}
	return 0
}
