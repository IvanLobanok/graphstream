// Package replayer schedules events relative to the first timestamp.
package replayer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/IvanLobanok/graphstream/internal/event"
	"github.com/IvanLobanok/graphstream/internal/parser"
)

type Config struct {
	Mode     string `yaml:"mode"`
	Speed    int    `yaml:"speed"`
	LogLimit int    `yaml:"log_limit"`
}

func (c Config) Validate() error {
	if c.Mode != "fast" && c.Mode != "scaled" {
		return fmt.Errorf("unknown replay mode %q", c.Mode)
	}
	if c.Speed != 1 && c.Speed != 10 && c.Speed != 100 {
		return errors.New("speed must be 1, 10 or 100")
	}
	if c.LogLimit < 0 {
		return errors.New("negative log_limit")
	}
	return nil
}

func Run(ctx context.Context, r *parser.Reader, cfg Config, emit func(event.Event) error) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	var origin time.Time
	var first int64
	for {
		e, err := r.Next(ctx)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if cfg.Mode == "scaled" {
			if origin.IsZero() {
				first = e.TsMs
				origin = time.Now()
			}
			// Unsigned subtraction also covers a span crossing the Unix epoch.
			delta := uint64(e.TsMs) - uint64(first)
			nsPerMs := uint64(time.Millisecond) / uint64(cfg.Speed)
			if delta > math.MaxInt64/nsPerMs {
				return fmt.Errorf("line %d: scaled duration overflows", r.Line())
			}
			if delay := time.Until(origin.Add(time.Duration(delta * nsPerMs))); delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
		}
		if err := emit(e); err != nil {
			return fmt.Errorf("line %d: %w", r.Line(), err)
		}
	}
}
