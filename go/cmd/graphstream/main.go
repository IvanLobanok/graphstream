// Command graphstream computes cumulative host features from canonical flow records.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/IvanLobanok/graphstream/internal/event"
	"github.com/IvanLobanok/graphstream/internal/features"
	"github.com/IvanLobanok/graphstream/internal/graph"
	"github.com/IvanLobanok/graphstream/internal/parser"
	"github.com/IvanLobanok/graphstream/internal/replayer"
	"gopkg.in/yaml.v3"
)

func options(args []string) (string, string, replayer.Config, error) {
	cfg := replayer.Config{Mode: "fast", Speed: 1, LogLimit: 10}
	fs := flag.NewFlagSet("features", flag.ContinueOnError)
	input := fs.String("input", "", "canonical input CSV")
	output := fs.String("out", "", "cumulative feature CSV")
	config := fs.String("config", "", "replay configuration (YAML)")
	mode := fs.String("mode", cfg.Mode, "fast or scaled")
	speed := fs.Int("speed", cfg.Speed, "clock multiplier (1, 10, 100)")
	limit := fs.Int("log-limit", cfg.LogLimit, "maximum logged bad rows")
	if err := fs.Parse(args); err != nil {
		return "", "", cfg, err
	}
	if fs.NArg() != 0 || *input == "" || *output == "" {
		return "", "", cfg, errors.New("features requires --input FILE --out FILE")
	}
	if *config != "" {
		data, err := os.ReadFile(*config)
		if err != nil {
			return "", "", cfg, err
		}
		d := yaml.NewDecoder(bytes.NewReader(data))
		d.KnownFields(true)
		if err := d.Decode(&cfg); err != nil {
			return "", "", cfg, fmt.Errorf("read config: %w", err)
		}
		if err := d.Decode(new(any)); err != io.EOF {
			return "", "", cfg, errors.New("expected one YAML document")
		}
	}
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "mode":
			cfg.Mode = *mode
		case "speed":
			cfg.Speed = *speed
		case "log-limit":
			cfg.LogLimit = *limit
		}
	})
	return *input, *output, cfg, cfg.Validate()
}

func run(ctx context.Context, args []string, logs io.Writer) error {
	if len(args) > 0 && (args[0] == "run" || args[0] == "bench") {
		return runWindows(ctx, args[1:], logs, args[0] == "bench")
	}
	if len(args) == 0 || args[0] != "features" {
		return errors.New("usage: graphstream features --input FILE --out FILE")
	}
	input, output, cfg, err := options(args[1:])
	if err != nil {
		return err
	}
	f, err := os.Open(input)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	src, err := f.Stat()
	if err != nil {
		return err
	}
	if dst, err := os.Stat(output); err == nil && os.SameFile(src, dst) {
		return errors.New("input and output refer to the same file")
	}
	logger := log.New(logs, "", 0)
	r, err := parser.New(f, cfg.LogLimit, logger.Printf)
	if err != nil {
		return err
	}
	var g graph.Graph
	err = replayer.Run(ctx, r, cfg, func(e event.Event) error { return g.AddEvent(e.Flow) })
	logger.Printf("accepted=%d rejected=%d hosts=%d", r.Valid, r.Invalid, r.Hosts.Len())
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(output), ".features-*")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.Remove(tmp.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			logger.Printf("temporary output cleanup: %v", err)
		}
	}()
	err = features.Write(tmp, &g, &r.Hosts)
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), output)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
