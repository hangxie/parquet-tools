package schema

import (
	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// DecodeStatistics decodes a parquet.Statistics object into human-readable min/max values.
// Returns (nil, nil) for nil/empty statistics, nodes with undefined sort order, or on error.
func (node *SchemaNode) DecodeStatistics(stats *format.Statistics) (min, max any) {
	if node.UndefinedSortOrder {
		return nil, nil
	}
	rawMin, rawMax, err := parquet.DecodeStatisticsMinMax(&node.SchemaElement, stats)
	if err != nil {
		return nil, nil
	}
	min, _ = parquet.ConvertValue(rawMin, &node.SchemaElement)
	max, _ = parquet.ConvertValue(rawMax, &node.SchemaElement)
	return min, max
}
