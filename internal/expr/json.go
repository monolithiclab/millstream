package expr

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// DecodeValue decodes exactly one JSON value into plain Go values, numbers as int64 when integral and float64
// otherwise, matching how values are read from YAML. Expressions compare such values, so every JSON document that
// reaches CEL (variables, payloads), in the engine or in a stock action, goes through it.
func DecodeValue(raw string) (any, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing data after the JSON value")
	}
	return NormalizeNumbers(v)
}

// NormalizeNumbers replaces each json.Number in v, a value decoded with UseNumber, by an int64 when integral and a
// float64 otherwise, in place where v is a list or a map.
func NormalizeNumbers(v any) (any, error) {
	var err error
	switch t := v.(type) {
	case json.Number:
		if !strings.ContainsAny(string(t), ".eE") {
			if i, err := strconv.ParseInt(string(t), 10, 64); err == nil {
				return i, nil
			}
		}
		f, err := t.Float64()
		if err != nil {
			return nil, fmt.Errorf("number %s out of range", t)
		}
		return f, nil
	case []any:
		for i := range t {
			if t[i], err = NormalizeNumbers(t[i]); err != nil {
				return nil, err
			}
		}
	case map[string]any:
		for k := range t {
			if t[k], err = NormalizeNumbers(t[k]); err != nil {
				return nil, err
			}
		}
	}
	return v, nil
}
