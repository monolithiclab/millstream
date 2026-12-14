package pipeline

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/monolithiclab/millstream/internal/expr"
)

// DecodeValue decodes exactly one JSON value as expressions see it: expr.DecodeValue.
func DecodeValue(raw string) (any, error) { return expr.DecodeValue(raw) }

// UnmarshalPipeline decodes a pipeline encoded with encoding/json, as the store keeps each revision's pipeline. The
// free-form values (variable defaults, config, schemas, insights, improve) get the same number types as when parsed
// from YAML, so a pipeline read back from the store resolves and interpolates exactly like the original.
func UnmarshalPipeline(data []byte) (*Pipeline, error) {
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	var p Pipeline
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("decode pipeline: %w", err)
	}
	var err error
	norm := func(v any) any {
		n, e := expr.NormalizeNumbers(v)
		if e != nil && err == nil {
			err = e
		}
		return n
	}
	for k, v := range p.Vars {
		p.Vars[k] = norm(v)
	}
	for k, t := range p.Triggers {
		t.InputSchema = norm(t.InputSchema)
		p.Triggers[k] = t
	}
	for k, s := range p.Streams {
		s.Schema = norm(s.Schema)
		p.Streams[k] = s
	}
	for k, s := range p.Steps {
		if s.Config != nil {
			s.Config = norm(s.Config).(map[string]any)
		}
		p.Steps[k] = s
	}
	if p.Insights != nil {
		p.Insights = norm(p.Insights).(map[string]any)
	}
	if p.Improve != nil {
		p.Improve = norm(p.Improve).(map[string]any)
	}
	if err != nil {
		return nil, fmt.Errorf("decode pipeline: %w", err)
	}
	return &p, nil
}
