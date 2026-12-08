package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tisonkun/opendigger-scopedb/internal/labels"
	"github.com/tisonkun/opendigger-scopedb/internal/r2"
	"github.com/tisonkun/opendigger-scopedb/internal/scopedb"
	"github.com/tisonkun/opendigger-scopedb/internal/syncer"
)

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: sync {apply-catalog|catchup|backfill|sync-labels} [flags]")
	}
	command := args[0]
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	catalog := fs.String("catalog", "catalog/opendigger.json", "schema catalog file")
	var ensure, force, dryRun bool
	var workers, lookback, lag int
	var from, to, dir, tarballURL string
	switch command {
	case "apply-catalog":
		ensure = true
	case "sync-labels":
		fs.StringVar(&dir, "dir", "", "read labels from a local directory")
		fs.StringVar(&tarballURL, "tarball-url", labels.DefaultTarballURL, "OpenDigger tarball URL")
		fs.BoolVar(&dryRun, "dry-run", false, "parse labels and print row counts")
		fs.BoolVar(&ensure, "ensure-catalog", false, "apply the catalog before syncing")
	case "catchup", "backfill":
		fs.BoolVar(&ensure, "ensure-catalog", false, "apply the catalog before syncing")
		fs.BoolVar(&force, "force", false, "delete and replay matching hours")
		fs.IntVar(&workers, "workers", 4, "concurrent batch uploads (1 to 8)")
		if command == "catchup" {
			fs.IntVar(&lookback, "lookback-hours", 24, "number of hourly archives")
			fs.IntVar(&lag, "lag-hours", 2, "hours behind the current UTC hour")
		} else {
			fs.StringVar(&from, "from", "", "first UTC archive hour (YYYY-MM-DD-H)")
			fs.StringVar(&to, "to", "", "last UTC archive hour (YYYY-MM-DD-H)")
		}
	default:
		return fmt.Errorf("unknown command %q", command)
	}
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	apiKey := os.Getenv("SCOPEDB_API_KEY")
	if !dryRun && apiKey == "" {
		return errors.New("SCOPEDB_API_KEY is required")
	}
	cfg := syncer.Config{Database: env("SCOPEDB_DATABASE", "scopedb"), Schema: env("SCOPEDB_SCHEMA", "opendigger"), Workers: workers}
	db := scopedb.NewClient(os.Getenv("SCOPEDB_ENDPOINT"), apiKey, nil)
	if ensure && !dryRun {
		data, err := os.ReadFile(*catalog)
		if err != nil {
			return err
		}
		if err := db.EnsureSchema(ctx, cfg.Database, cfg.Schema, data); err != nil {
			return err
		}
	}
	if command == "sync-labels" {
		start := time.Now()
		var ds *labels.Dataset
		var err error
		if dir != "" {
			ds, err = labels.LoadFromDir(dir)
		} else {
			ds, err = labels.LoadFromTarballURL(ctx, tarballURL, nil)
		}
		if err != nil {
			return err
		}
		if dryRun {
			log.Printf("dry-run labels=%d flattened=%d hierarchy=%d", len(ds.Labels), len(ds.Flattened), len(ds.Hierarchy))
			return nil
		}
		result, err := labels.Sync(ctx, db, cfg.Database, cfg.Schema, ds)
		if err != nil {
			return err
		}
		log.Printf("labels=%d flattened=%d hierarchy=%d elapsed=%s", result.Labels, result.Flattened, result.Hierarchy, time.Since(start).Round(time.Millisecond))
		return nil
	}
	s := syncer.New(r2.NewClient(os.Getenv("R2_BASE_URL"), nil), db, cfg)
	var err error
	switch command {
	case "catchup":
		_, err = s.Catchup(ctx, lookback, lag, force)
	case "backfill":
		_, err = s.Backfill(ctx, from, to, force)
	}
	return err
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Fatal(err)
	}
}
