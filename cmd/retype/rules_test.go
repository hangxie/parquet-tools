package retype

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"

	"github.com/stretchr/testify/require"

	pschema "github.com/hangxie/parquet-tools/schema"
)

func TestGetActiveRulesOrder(t *testing.T) {
	cmd := Cmd{Int96ToTimestamp: true, GeoToBinary: true}
	rules := cmd.getActiveRules()
	if len(rules) != 2 {
		t.Fatalf("getActiveRules() returned %d rules, want 2", len(rules))
	}
	if rules[0] != RuleRegistry[RuleInt96ToTimestamp] || rules[1] != RuleRegistry[RuleGeoToBinary] {
		t.Fatal("getActiveRules() did not preserve registry order")
	}
}

// A repeated field inside a LIST or MAP is already a collection, however the parent is annotated.
func TestRepeatedToListMatchSchema(t *testing.T) {
	group := func(converted *format.ConvertedType, logical *format.LogicalType) *pschema.SchemaNode {
		return &pschema.SchemaNode{SchemaElement: format.SchemaElement{ConvertedType: converted, LogicalType: logical}}
	}
	testCases := map[string]struct {
		parent *pschema.SchemaNode
		want   bool
	}{
		"no parent":           {want: true},
		"plain group":         {parent: group(nil, nil), want: true},
		"logical LIST":        {parent: group(nil, &format.LogicalType{LIST: format.NewListType()})},
		"logical MAP":         {parent: group(nil, &format.LogicalType{MAP: format.NewMapType()})},
		"converted LIST only": {parent: group(new(format.ConvertedType_LIST), nil)},
		"converted MAP only":  {parent: group(new(format.ConvertedType_MAP), nil)},
	}
	node := &pschema.SchemaNode{SchemaElement: format.SchemaElement{RepetitionType: new(format.FieldRepetitionType_REPEATED)}}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, RuleRegistry[RuleRepeatedToList].MatchSchema(node, tc.parent))
		})
	}
}

func TestRuleConvertersRejectInvalidInput(t *testing.T) {
	testCases := map[string]struct {
		rule  RuleID
		value any
		err   string
	}{
		"float16-type": {
			rule:  RuleFloat16ToFloat32,
			value: 1,
			err:   "expected string for FLOAT16",
		},
		"variant-json": {
			rule:  RuleVariantToString,
			value: func() {},
			err:   "failed to marshal VARIANT to JSON",
		},
		"uuid-type": {
			rule:  RuleUuidToString,
			value: 1,
			err:   "expected string for UUID",
		},
		"repeated-type": {
			rule:  RuleRepeatedToList,
			value: 1,
			err:   "expected slice for repeated field",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			value, err := RuleRegistry[tc.rule].ConvertData(tc.value)
			require.Nil(t, value)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestInt96TimestampRange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		nanos  int64
		offset time.Duration
	}{
		{"minimum", math.MinInt64, 0},
		{"maximum", math.MaxInt64, 0},
		{"below", math.MinInt64, -time.Nanosecond},
		{"above", math.MaxInt64, time.Nanosecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := time.Unix(0, tc.nanos).UTC().Add(tc.offset)
			got, err := int96ToNanos(string(parquet.TimeToINT96(ts)))
			if tc.offset != 0 {
				require.ErrorIs(t, err, strconv.ErrRange)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.nanos, got)
		})
	}
}
