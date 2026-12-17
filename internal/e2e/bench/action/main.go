//go:build e2e

// Command action is the benchmark's only action (internal/e2e/bench), in three modes named by its config: feed turns
// a webhook's {"count": n} into n items of 2 KB; work waits, as a step calling something would, and passes its item
// on; last works too, then appends the item's latency to the file the benchmark reads.
package main

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// item is what flows through the steps. A feed's own input holds Count alone.
type item struct {
	Count int    `json:"count,omitempty"`
	FedAt int64  `json:"fedAt,omitempty"` // Unix milliseconds
	Pad   string `json:"pad,omitempty"`
}

type config struct {
	Mode   string `json:"mode"`
	WorkMs int    `json:"workMs"`
	Out    string `json:"out"`
}

// padding makes an item's payload 2 KB.
var padding = strings.Repeat("x", 2000)

func main() {
	millstream.MapKeyed(func(c millstream.Context, in item) ([]millstream.Keyed[item], error) {
		var cfg config
		if err := c.ConfigInto(&cfg); err != nil {
			return nil, err
		}
		if cfg.Mode == "feed" {
			outs := make([]millstream.Keyed[item], in.Count)
			now := time.Now().UnixMilli()
			for i := range outs {
				outs[i] = millstream.Keyed[item]{Key: strconv.Itoa(i), Value: item{FedAt: now, Pad: padding}}
			}
			return outs, nil
		}
		time.Sleep(time.Duration(cfg.WorkMs) * time.Millisecond)
		if cfg.Mode == "last" {
			if err := record(cfg.Out, time.Now().UnixMilli()-in.FedAt); err != nil {
				return nil, err
			}
		}
		return []millstream.Keyed[item]{{Key: c.Item().Key, Value: in}}, nil
	})
}

// record appends one line in one write, so the lines of the processes sharing the file never mix.
func record(path string, ms int64) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) // #nosec G304 -- the benchmark's own file
	if err != nil {
		return err
	}
	_, werr := fmt.Fprintln(f, ms)
	return errors.Join(werr, f.Close())
}
