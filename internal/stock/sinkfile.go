package stock

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	millstream "github.com/monolithiclab/millstream/sdk/go"
)

// sinkConfig is sink-file's config (M6 spec section 2); the manifest's schema holds the same rules.
type sinkConfig struct {
	Path   string `json:"path"`
	Format string `json:"format"`
}

// sinkFile is sink-file's handler. sync makes a file's data durable: the real one, (*os.File).Sync, except in tests.
type sinkFile struct {
	sync func(*os.File) error
}

// newSinkFile is sink-file's handler. The config comes with the first delivery, so it is checked then; a config
// error fails every delivery, not retryably. It emits no outputs.
func newSinkFile(string) millstream.Handler {
	return (&sinkFile{sync: (*os.File).Sync}).handler()
}

func (s *sinkFile) handler() millstream.Handler {
	var (
		cfg    *sinkConfig
		cfgErr error
	)
	return millstream.MapHandler(func(c millstream.Context, item json.RawMessage) ([]struct{}, error) {
		if cfg == nil && cfgErr == nil {
			cfg, cfgErr = newSinkConfig(c)
		}
		if cfgErr != nil {
			return nil, cfgErr
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, item); err != nil {
			return nil, fmt.Errorf("item: %w", err)
		}
		err := s.write(*cfg, compact.Bytes())
		if err == nil {
			return nil, nil
		}
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, errNotArray) {
			return nil, err // a missing directory or a foreign file does not mend on retry
		}
		return nil, millstream.Retryable(err)
	})
}

// write adds item, compact JSON, to the file, holding the file's lock: writers in other processes wait.
func (s *sinkFile) write(cfg sinkConfig, item []byte) error {
	lock, err := os.OpenFile(cfg.Path+".lock", os.O_RDWR|os.O_CREATE, 0o600) // #nosec G304 -- the configured path
	if err != nil {
		return fmt.Errorf("%s: %w", cfg.Path, err)
	}
	defer func() { _ = lock.Close() }()                                    // closing releases the lock
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil { // #nosec G115 -- a file descriptor
		return fmt.Errorf("lock %s: %w", cfg.Path, err)
	}
	if cfg.Format == "json" {
		return s.appendJSON(cfg.Path, item)
	}
	return s.appendJSONL(cfg.Path, item)
}

func newSinkConfig(c millstream.Context) (*sinkConfig, error) {
	var cfg sinkConfig
	if err := c.ConfigInto(&cfg); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if !filepath.IsAbs(cfg.Path) {
		return nil, fmt.Errorf("config: path %q: must be absolute, as a stock action's working directory is scratch space emptied before each delivery", cfg.Path)
	}
	switch cfg.Format {
	case "":
		cfg.Format = "jsonl"
	case "jsonl", "json":
	default:
		return nil, fmt.Errorf("config: format %q: want jsonl or json", cfg.Format)
	}
	return &cfg, nil
}

// appendJSONL appends item as one line and syncs it. The file is created when missing, but not its directory. A
// last line left without its newline, by a crash between write and sync, ends first, so it never swallows item.
func (s *sinkFile) appendJSONL(path string, item []byte) error {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o600) // #nosec G304 -- the configured path
	if err != nil {
		return err
	}
	line := slices.Concat(item, []byte{'\n'})
	if info, err := f.Stat(); err != nil {
		_ = f.Close()
		return err
	} else if size := info.Size(); size > 0 {
		var last [1]byte
		if _, err := f.ReadAt(last[:], size-1); err != nil {
			_ = f.Close()
			return fmt.Errorf("read %s: %w", path, err)
		}
		if last[0] != '\n' {
			line = slices.Concat([]byte{'\n'}, line)
		}
	}
	if _, err := f.Write(line); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := s.sync(f); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync %s: %w", path, err)
	}
	return f.Close()
}

// errNotArray marks an existing file that is not a JSON array.
var errNotArray = errors.New("not a JSON array")

// appendJSON adds item to the JSON array in path, creating it when missing or empty. The array is rewritten through
// a temporary file in the same directory, renamed over path, and the directory synced, so the file is a valid array
// at every moment.
func (s *sinkFile) appendJSON(path string, item []byte) error {
	var items []json.RawMessage
	switch data, err := os.ReadFile(path); { // #nosec G304 -- the configured path
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return err
	case len(data) == 0: // created empty, as by touch: an empty array
	default:
		if err := json.Unmarshal(data, &items); err != nil {
			return fmt.Errorf("%s: %w: %w", path, errNotArray, err)
		}
	}
	data, err := json.Marshal(append(items, item))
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
		werr = s.sync(tmp)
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
	serr := s.sync(d)
	if cerr := d.Close(); serr == nil {
		serr = cerr
	}
	return serr
}
