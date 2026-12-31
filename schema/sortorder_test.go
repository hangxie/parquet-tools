package schema

import (
	"testing"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"
)

func TestMarkUndefinedSortOrder(t *testing.T) {
	t.Run("variant children marked", func(t *testing.T) {
		metadata := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name: "metadata",
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
			},
		}
		value := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name: "value",
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
			},
		}
		variantNode := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name: "Variant",
				LogicalType: &format.LogicalType{
					VARIANT: &format.VariantType{},
				},
			},
			Children: []*SchemaNode{metadata, value},
		}
		root := &SchemaNode{
			SchemaElement: format.SchemaElement{Name: "root"},
			Children:      []*SchemaNode{variantNode},
		}

		markUndefinedSortOrder(root)

		require.False(t, root.UndefinedSortOrder)
		require.False(t, variantNode.UndefinedSortOrder)
		require.True(t, metadata.UndefinedSortOrder)
		require.True(t, value.UndefinedSortOrder)
	})

	t.Run("non-variant children not marked", func(t *testing.T) {
		child := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name: "col1",
				Type: format.TypePtr(format.Type_INT32),
			},
		}
		root := &SchemaNode{
			SchemaElement: format.SchemaElement{Name: "root"},
			Children:      []*SchemaNode{child},
		}

		markUndefinedSortOrder(root)

		require.False(t, root.UndefinedSortOrder)
		require.False(t, child.UndefinedSortOrder)
	})

	t.Run("geometry marked", func(t *testing.T) {
		node := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name: "geo",
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{
					GEOMETRY: &format.GeometryType{},
				},
			},
		}
		root := &SchemaNode{
			SchemaElement: format.SchemaElement{Name: "root"},
			Children:      []*SchemaNode{node},
		}

		markUndefinedSortOrder(root)

		require.True(t, node.UndefinedSortOrder)
		require.False(t, root.UndefinedSortOrder)
	})

	t.Run("geography marked", func(t *testing.T) {
		node := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name: "geo",
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
				LogicalType: &format.LogicalType{
					GEOGRAPHY: &format.GeographyType{},
				},
			},
		}
		root := &SchemaNode{
			SchemaElement: format.SchemaElement{Name: "root"},
			Children:      []*SchemaNode{node},
		}

		markUndefinedSortOrder(root)

		require.True(t, node.UndefinedSortOrder)
	})

	t.Run("interval marked", func(t *testing.T) {
		node := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name:          "interval",
				Type:          format.TypePtr(format.Type_FIXED_LEN_BYTE_ARRAY),
				ConvertedType: format.ConvertedTypePtr(format.ConvertedType_INTERVAL),
			},
		}
		root := &SchemaNode{
			SchemaElement: format.SchemaElement{Name: "root"},
			Children:      []*SchemaNode{node},
		}

		markUndefinedSortOrder(root)

		require.True(t, node.UndefinedSortOrder)
	})

	t.Run("nested variant descendants marked", func(t *testing.T) {
		grandchild := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name: "nested",
				Type: format.TypePtr(format.Type_BYTE_ARRAY),
			},
		}
		child := &SchemaNode{
			SchemaElement: format.SchemaElement{Name: "inner"},
			Children:      []*SchemaNode{grandchild},
		}
		variantNode := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name: "Variant",
				LogicalType: &format.LogicalType{
					VARIANT: &format.VariantType{},
				},
			},
			Children: []*SchemaNode{child},
		}
		root := &SchemaNode{
			SchemaElement: format.SchemaElement{Name: "root"},
			Children:      []*SchemaNode{variantNode},
		}

		markUndefinedSortOrder(root)

		require.True(t, child.UndefinedSortOrder)
		require.True(t, grandchild.UndefinedSortOrder)
	})

	t.Run("unknown marked", func(t *testing.T) {
		node := &SchemaNode{
			SchemaElement: format.SchemaElement{
				Name:        "unknown_col",
				Type:        format.TypePtr(format.Type_INT32),
				LogicalType: &format.LogicalType{UNKNOWN: &format.NullType{}},
			},
		}
		root := &SchemaNode{
			SchemaElement: format.SchemaElement{Name: "root"},
			Children:      []*SchemaNode{node},
		}

		markUndefinedSortOrder(root)

		require.True(t, node.UndefinedSortOrder)
		require.False(t, root.UndefinedSortOrder)
	})
}
