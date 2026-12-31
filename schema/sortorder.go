package schema

import (
	"github.com/parquet-tools/parquet-go/format"
)

// markUndefinedSortOrder recursively marks nodes whose sort order is
// undefined per the Parquet spec, so that DecodeStatistics skips min/max.
//   - GEOMETRY, GEOGRAPHY: marked on the node itself (leaf with logical type)
//   - INTERVAL: marked on the node itself (leaf with converted type)
//   - VARIANT: a STRUCT whose logical type is on the parent, so all descendants are marked
func markUndefinedSortOrder(node *SchemaNode) {
	if node.LogicalType != nil {
		if node.LogicalType.IsSetGEOMETRY() || node.LogicalType.IsSetGEOGRAPHY() || node.LogicalType.IsSetUNKNOWN() {
			node.UndefinedSortOrder = true
			return
		}
		if node.LogicalType.IsSetVARIANT() {
			markAllDescendants(node)
			return
		}
	}
	if node.ConvertedType != nil && *node.ConvertedType == format.ConvertedType_INTERVAL {
		node.UndefinedSortOrder = true
		return
	}
	for _, child := range node.Children {
		markUndefinedSortOrder(child)
	}
}

func markAllDescendants(node *SchemaNode) {
	for _, child := range node.Children {
		child.UndefinedSortOrder = true
		markAllDescendants(child)
	}
}
