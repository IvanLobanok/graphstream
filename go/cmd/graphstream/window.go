package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/IvanLobanok/graphstream/internal/detect"
	"github.com/IvanLobanok/graphstream/internal/parser"
	"github.com/IvanLobanok/graphstream/internal/pipeline"
	"github.com/IvanLobanok/graphstream/internal/splits"
	"github.com/IvanLobanok/graphstream/internal/window"
	"gopkg.in/yaml.v3"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

func runWindows(ctx context.Context, args []string, logs io.Writer, benchmark bool) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	path := fs.String("config", "", "run YAML")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg := pipeline.Defaults()
	data, err := os.ReadFile(*path)
	if err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err = dec.Decode(&cfg); err != nil {
		return err
	}
	if benchmark {
		cfg.Measure = true
	}
	if err = cfg.Validate(); err != nil {
		return err
	}
	if cfg.Out == "" {
		return errors.New("missing output directory")
	}
	model, err := detect.New(cfg.Detector, cfg.Seed)
	if err != nil {
		return err
	}
	manifest, err := splits.Load(cfg.Manifest)
	if err != nil {
		return err
	}
	in, err := os.Open(cfg.Input)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	r, err := parser.New(in, 10, log.New(logs, "", 0).Printf)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(cfg.Out, 0755); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(cfg.Out, ".run-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	files := []string{"predictions.csv"}
	if cfg.Export {
		files = append(files, "features.csv")
	}
	writers := make([]*csv.Writer, len(files))
	var handles []*os.File
	defer func() {
		for _, f := range handles {
			_ = f.Close()
		}
	}()
	for i, name := range files {
		f, err := os.Create(filepath.Join(tmp, name))
		if err != nil {
			return err
		}
		handles = append(handles, f)
		writers[i] = csv.NewWriter(f)
	}
	header := "host,window_id,window_start_ms,split,score,label"
	if err = writers[0].Write(strings.Split(header, ",")); err != nil {
		return err
	}
	if cfg.Export {
		if err = writers[1].Write(strings.Split("host,window_id,window_start_ms,split,label,out_deg,in_deg,uniq_out,uniq_in,new_out,new_in,failed_ratio_out,bytes_out,bytes_in", ",")); err != nil {
			return err
		}
	}
	format := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	stats, err := pipeline.Stream(ctx, r, cfg, manifest.T0, func(id, start int64, rows []window.Row) error {
		split := manifest.Assign(start, start+cfg.Window)
		if split == "gap" {
			return nil
		}
		sort.Slice(rows, func(i, j int) bool { return r.Hosts.Name(rows[i].Host) < r.Hosts.Name(rows[j].Host) })
		for i, row := range rows {
			label := "0"
			if row.Label {
				label = "1"
			}
			keys := []string{r.Hosts.Name(row.Host), strconv.FormatInt(id, 10), strconv.FormatInt(start, 10), split}
			if cfg.Export {
				line := append(append([]string{}, keys...), label)
				for _, v := range row.F {
					line = append(line, format(v))
				}
				if err := writers[1].Write(line); err != nil {
					return err
				}
			}
			f := detect.Transform(row.F)
			for j := cfg.Mask; j < len(f); j++ {
				f[j] = 0
			}
			rows[i].F = f
			if err := writers[0].Write(append(keys, format(model.Score(f)), label)); err != nil {
				return err
			}
		}
		for _, row := range rows {
			if split == "train" {
				model.Learn(row.F)
			} else if cfg.Online {
				model.Update(row.F)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, w := range writers {
		w.Flush()
		if err = w.Error(); err != nil {
			return err
		}
	}
	for _, f := range handles {
		if err = f.Close(); err != nil {
			return err
		}
	}
	handles = nil
	meta, err := json.MarshalIndent(map[string]any{"config": cfg, "stats": stats, "rejected": r.Invalid}, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(tmp, "run_meta.json"), meta, 0644); err != nil {
		return err
	}
	for _, name := range append(files, "run_meta.json") {
		if err = os.Rename(filepath.Join(tmp, name), filepath.Join(cfg.Out, name)); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintln(logs, string(meta))
	return err
}
