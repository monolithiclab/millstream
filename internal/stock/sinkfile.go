package stock

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// sinkConfig is sink-file's config (M6 spec section 2); the manifest's schema holds the same rules.
type sinkConfig struct {
	Path   string `json:"path"`
	Format string `json:"format"`
}

// newSinkFile is sink-file's handler. The config comes with the first delivery, so it is checked then; a config
// error fails every delivery, not retryably. It emits no outputs.
func newSinkFile(string) millstream.Handler {
	var (
		cfg    sinkConfig
		cfgErr error
		loaded bool
	)
	return millstream.MapHandler(func(c millstream.Context, item json.RawMessage) ([]struct{}, error) {
		if !loaded {
			loaded = true
			cfg, cfgErr = newSinkConfig(c)
		}
		if cfgErr != nil {
			return nil, cfgErr
		}
		var err error
		if cfg.Format == "json" {
			err = appendJSON(cfg.Path, item)
		} else {
			err = appendJSONL(cfg.Path, item)
		}
		if err == nil {
			return nil, nil
		}
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, errNotArray) {
			return nil, err // a missing directory or a foreign file does not mend on retry
		}
		return nil, millstream.Retryable(err)
	})
}

func newSinkConfig(c millstream.Context) (sinkConfig, error) {
	var cfg sinkConfig
	if err := c.ConfigInto(&cfg); err != nil {
		return cfg, fmt.Errorf("config: %w", err)
	}
	if !filepath.IsAbs(cfg.Path) {
		return cfg, fmt.Errorf("config: path %q: must be absolute, as a stock action's working directory is scratch space emptied before each delivery", cfg.Path)
	}
	switch cfg.Format {
	case "":
		cfg.Format = "jsonl"
	case "jsonl", "json":
	default:
		return cfg, fmt.Errorf("config: format %q: want jsonl or json", cfg.Format)
	}
	return cfg, nil
}

// appendJSONL appends item as one line and syncs it. The file is created when missing, but not its directory.
func appendJSONL(path string, item json.RawMessage) error {
	var line bytes.Buffer
	if err := json.Compact(&line, item); err != nil {
		return fmt.Errorf("item: %w", err)
	}
	line.WriteByte('\n')
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) // #nosec G304 -- the configured path
	if err != nil {
		return err
	}
	if _, err := f.Write(line.Bytes()); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync %s: %w", path, err)
	}
	return f.Close()
}

// errNotArray marks an existing file that is not a JSON array.
var errNotArray = errors.New("not a JSON array")

// appendJSON adds item to the JSON array in path, creating it when missing. The array is rewritten through a
// temporary file in the same directory, renamed over path, and the directory synced, so the file is a valid array at
// every moment.
func appendJSON(path string, item json.RawMessage) error {
	var items []json.RawMessage
	switch data, err := os.ReadFile(path); { // #nosec G304 -- the configured path
	case errors.Is(err, fs.ErrNotExist):
		if _, err := os.Stat(filepath.Dir(path)); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	case err != nil:
		return err
	default:
		if err := json.Unmarshal(data, &items); err != nil {
			return fmt.Errorf("%s: %w: %w", path, errNotArray, err)
		}
	}
	items = append(items, item)
	data, err := json.Marshal(items)
	if err != nil {
		return fmt.Errorf("item: %w", err)
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".sink-file-*")
	if err != nil {
		return err
	}
	_, werr := tmp.Write(append(data, '\n'))
	if werr == nil {
		werr = tmp.Sync()
	}
	if cerr := tmp.Close(); werr == nil {
		werr = cerr
	}
	if werr == nil {
		werr = os.Rename(tmp.Name(), path)
	}
	if werr != nil {
		_ = os.Remove(tmp.Name())
		return fmt.Errorf("write %s: %w", path, werr)
	}
	d, err := os.Open(dir) // #nosec G304 -- the configured path's directory
	if err != nil {
		return err
	}
	serr := d.Sync()
	if cerr := d.Close(); serr == nil {
		serr = cerr
	}
	return serr
}
