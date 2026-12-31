package schema

import (
	"testing"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"
)

func TestDecodeStatisticsNil(t *testing.T) {
	minValue, maxValue := (&SchemaNode{}).DecodeStatistics(nil)
	if minValue != nil || maxValue != nil {
		t.Fatalf("DecodeStatistics(nil) = (%v, %v), want (nil, nil)", minValue, maxValue)
	}
}

func TestDecodeStatisticsInvalidType(t *testing.T) {
	invalidType := format.Type(999)
	minValue, maxValue := (&SchemaNode{
		SchemaElement: format.SchemaElement{Type: &invalidType},
	}).DecodeStatistics(&format.Statistics{MinValue: []byte{1}, MaxValue: []byte{2}})
	require.Nil(t, minValue)
	require.Nil(t, maxValue)
}

// FuzzDecodeStatistics feeds arbitrary min/max payloads through the decoder that
// backs meta and inspect output, where a truncated or oversized bound has to
// come back as nil rather than panic.
func FuzzDecodeStatistics(f *testing.F) {
	f.Add(uint8(1), uint8(0), int32(4), int32(0), []byte{0, 0, 0, 0}, []byte{1})
	f.Add(uint8(4), uint8(1), int32(4), int32(0), []byte{0x7f, 0xc0, 0, 0}, []byte{0xff, 0x80, 0, 0})
	f.Add(uint8(7), uint8(2), int32(16), int32(38), []byte{1, 2, 3}, []byte{})

	physicalTypes := []format.Type{
		format.Type_BOOLEAN,
		format.Type_INT32,
		format.Type_INT64,
		format.Type_INT96,
		format.Type_FLOAT,
		format.Type_DOUBLE,
		format.Type_BYTE_ARRAY,
		format.Type_FIXED_LEN_BYTE_ARRAY,
	}
	convertedTypes := []*format.ConvertedType{
		nil,
		format.ConvertedTypePtr(format.ConvertedType_UTF8),
		format.ConvertedTypePtr(format.ConvertedType_DECIMAL),
		format.ConvertedTypePtr(format.ConvertedType_DATE),
		format.ConvertedTypePtr(format.ConvertedType_TIMESTAMP_MICROS),
		format.ConvertedTypePtr(format.ConvertedType_INTERVAL),
		format.ConvertedTypePtr(format.ConvertedType_UINT_64),
	}
	logicalTypes := []*format.LogicalType{
		nil,
		{FLOAT16: format.NewFloat16Type()},
		{UUID: format.NewUUIDType()},
		{DECIMAL: &format.DecimalType{Scale: 2, Precision: 9}},
	}

	f.Fuzz(func(t *testing.T, typeIndex, annotationIndex uint8, typeLength, precision int32, minValue, maxValue []byte) {
		physicalType := physicalTypes[int(typeIndex)%len(physicalTypes)]
		node := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Type:          &physicalType,
				ConvertedType: convertedTypes[int(annotationIndex)%len(convertedTypes)],
				LogicalType:   logicalTypes[int(annotationIndex)%len(logicalTypes)],
				TypeLength:    &typeLength,
				Precision:     &precision,
				Scale:         &precision,
			},
		}
		node.DecodeStatistics(&format.Statistics{MinValue: minValue, MaxValue: maxValue})
		node.DecodeStatistics(&format.Statistics{Min: minValue, Max: maxValue})
	})
}
