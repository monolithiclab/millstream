package expr

import (
	"reflect"
	"testing"
)

// TestDecodeValue: integral numbers are int64, past 2^53 included, others float64; trailing data is an error.
func TestDecodeValue(t *testing.T) {
	t.Parallel()
	v, err := DecodeValue(`{"a": 1, "b": 1.5, "c": [2], "d": 9007199254740993}`)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"a": int64(1), "b": 1.5, "c": []any{int64(2)}, "d": int64(9007199254740993)}
	if !reflect.DeepEqual(v, want) {
		t.Errorf("DecodeValue = %#v", v)
	}
	if _, err := DecodeValue(`1 2`); err == nil {
		t.Error("trailing data accepted")
	}
}
