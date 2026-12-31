package retype

import (
	"reflect"
	"testing"
	"time"

	"github.com/parquet-tools/parquet-go"
	"github.com/stretchr/testify/require"
)

func TestConverterWithoutDataRulesReturnsInput(t *testing.T) {
	converter := NewConverter([]*RetypeRule{{Name: "schema-only"}}, []map[string]struct{}{{}}, nil)
	input := struct{ Value string }{Value: "unchanged"}
	got, err := converter.Convert(input)
	if err != nil {
		t.Fatalf("Convert() error = %v", err)
	}
	if got != input {
		t.Fatalf("Convert() = %#v, want %#v", got, input)
	}
}

func TestConverterPreservesBinaryPayload(t *testing.T) {
	type row struct {
		Ts      []byte
		Payload []byte
	}
	c := NewConverter([]*RetypeRule{RuleRegistry[RuleInt96ToTimestamp]}, []map[string]struct{}{{"Ts": {}}}, nil)
	input := row{Ts: parquet.TimeToINT96(time.Unix(1, 0)), Payload: []byte{0, 255}}
	got, err := c.Convert(input)
	require.NoError(t, err)
	fields := reflect.ValueOf(got).Elem()
	require.Equal(t, int64(time.Second), fields.FieldByName("Ts").Int())
	require.Same(t, &input.Payload[0], &fields.FieldByName("Payload").Bytes()[0])
}
