package schema

import (
	"context"
	"fmt"
	goformat "go/format"
	"go/token"
	"go/types"
	"os"
	"testing"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"

	pio "github.com/hangxie/parquet-tools/io"
)

func TestGoStructNode(t *testing.T) {
	t.Run("good", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/all-types.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		typeStr, err := goStructNode{SchemaNode: *schemaRoot}.String()
		require.NoError(t, err)
		formatted, err := goformat.Source([]byte(typeStr))
		require.NoError(t, err)
		typeStr = string(formatted)

		expected, _ := os.ReadFile("../testdata/golden/schema-all-types-go.txt")
		// golden file has prefix of "type <root node name>"
		prefix := fmt.Sprintf("type %s ", schemaRoot.InNamePath[0])
		require.Equal(t, string(expected), prefix+typeStr+"\n")
	})

	t.Run("composite-map-key", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/map-value-map.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		mapType := format.ConvertedType_MAP
		// 2nd field is "Scores", whose 1st field is "Key_value", whose 1st field is map's key
		schemaRoot.Children[1].Children[0].Children[0].ConvertedType = &mapType
		_, err = goStructNode{SchemaNode: *schemaRoot}.String()
		require.Error(t, err)
		require.Contains(t, err.Error(), "go struct does not support MAP as MAP value in [Parquet_go_root.Scores]")
	})

	t.Run("composite-map-value", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/map-composite-value.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		_, err = goStructNode{SchemaNode: *schemaRoot}.String()
		require.Error(t, err)
		require.Contains(t, err.Error(), "go struct does not support LIST as MAP value in [Parquet_go_root.Scores]")
	})

	t.Run("invalid-scalar", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/good.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		// 1st field is "Shoe_brand"
		schemaRoot.Children[0].Type = nil
		_, err = goStructNode{SchemaNode: *schemaRoot}.String()
		require.Error(t, err)
		require.Contains(t, err.Error(), "type not set")
	})

	t.Run("invalid-list", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/all-types.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		invalidType := format.Type(999)
		// 45th field is "List", whose 1st field is "List", whose 1st field is "Element"
		schemaRoot.Children[45].Children[0].Children[0].Type = &invalidType
		_, err = goStructNode{SchemaNode: *schemaRoot}.String()
		require.Error(t, err)
		require.Contains(t, err.Error(), "unknown type: 999")
	})

	t.Run("invalid-map-key", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/all-types.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		invalidType := format.Type(999)
		// 45th field is "Map", whose 1st field is "Key_value", whose 1st field is map's key
		schemaRoot.Children[45].Children[0].Children[0].Type = &invalidType
		_, err = goStructNode{SchemaNode: *schemaRoot}.String()
		require.Error(t, err)
		require.Contains(t, err.Error(), "unknown type: 999")
	})

	t.Run("invalid-map-value", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/all-types.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		// 45th field is "Map", whose 1st field is "Key_value", whose 3rd field is map's value
		schemaRoot.Children[45].Children[0].Children[1].Type = nil
		schemaRoot.Children[45].Children[0].Children[1].ConvertedType = new(format.ConvertedType_BSON)
		_, err = goStructNode{SchemaNode: *schemaRoot}.String()
		require.Error(t, err)
		require.Contains(t, err.Error(), "type not set")
	})

	t.Run("invalid-list-element", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/list-of-list.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		_, err = goStructNode{SchemaNode: *schemaRoot}.String()
		require.Error(t, err)
		require.Contains(t, err.Error(), "go struct does not support LIST of LIST in [Parquet_go_root.Lol]")
	})

	t.Run("malformed-list", func(t *testing.T) {
		testCases := map[string]func(*SchemaNode){
			"no-child": func(list *SchemaNode) {
				list.Children = nil
			},
			"nil-child": func(list *SchemaNode) {
				list.Children = []*SchemaNode{nil}
			},
			"element-without-type": func(list *SchemaNode) {
				list.Children[0].Children = nil
				list.Children[0].LogicalType = nil
				list.Children[0].Type = nil
			},
			"multiple-children": func(list *SchemaNode) {
				list.Children = append(list.Children, list.Children[0])
			},
			"logical-type-element-not-repeated": func(list *SchemaNode) {
				element := list.Children[0].Children[0].Children[0].Children[0]
				element.RepetitionType = format.FieldRepetitionTypePtr(format.FieldRepetitionType_OPTIONAL)
				list.Children[0] = element
			},
			"struct-element-not-repeated": func(list *SchemaNode) {
				element := list.Children[0]
				element.Children = append(element.Children, element.Children[0])
				element.RepetitionType = format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED)
			},
			"interim-layer-not-repeated": func(list *SchemaNode) {
				list.Children[0].RepetitionType = nil
			},
			"scalar-element-not-repeated": func(list *SchemaNode) {
				list.Children[0].Children = nil
				list.Children[0].LogicalType = nil
				list.Children[0].Type = format.TypePtr(format.Type_INT32)
				list.Children[0].RepetitionType = format.FieldRepetitionTypePtr(format.FieldRepetitionType_OPTIONAL)
			},
		}

		for name, corrupt := range testCases {
			t.Run(name, func(t *testing.T) {
				option := pio.ReadOption{}
				uri := "../testdata/list-of-list.parquet"
				pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
				require.NoError(t, err)
				defer func() {
					_ = pr.PFile.Close()
				}()

				schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
				require.NoError(t, err)
				require.NotNil(t, schemaRoot)

				corrupt(schemaRoot.Children[0])
				_, err = goStructNode{SchemaNode: *schemaRoot}.String()
				require.Error(t, err)
				require.Contains(t, err.Error(), "invalid LIST structure in [lol]")
			})
		}
	})

	t.Run("two-level-list", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/list-of-list.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		schemaRoot, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, schemaRoot)

		// legacy 2-level LIST: the LIST group holds a repeated scalar element
		// without any logical type, ie "lol -> element" instead of
		// "lol -> list -> element"
		element := schemaRoot.Children[0].Children[0].Children[0]
		element.Type = format.TypePtr(format.Type_INT32)
		element.ConvertedType = nil
		element.LogicalType = nil
		element.RepetitionType = format.FieldRepetitionTypePtr(format.FieldRepetitionType_REPEATED)
		element.Children = nil
		schemaRoot.Children[0].Children[0] = element

		fieldStr, err := goStructNode{SchemaNode: *schemaRoot.Children[0]}.stringWithName()
		require.NoError(t, err)
		require.Equal(t, "Lol []int32 `parquet:\"name=lol, type=LIST, valuetype=INT32, convertedtype=LIST\"`", fieldStr)

		element.Type = format.TypePtr(format.Type(999))
		_, err = goStructNode{SchemaNode: *schemaRoot}.String()
		require.Error(t, err)
		require.Contains(t, err.Error(), "unknown type: 999")
	})

	t.Run("as-list", func(t *testing.T) {
		option := pio.ReadOption{}
		uri := "../testdata/gostruct-list.parquet"
		pr, err := pio.NewParquetFileReader(context.Background(), uri, option)
		require.NoError(t, err)
		defer func() {
			_ = pr.PFile.Close()
		}()

		root, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
		require.NoError(t, err)
		require.NotNil(t, root)

		// remove interim layer from schema tree, ie from
		// "ListName -> list -> element" to the 2-level "ListName -> element",
		// whose element is repeated
		for _, list := range root.Children {
			element := list.Children[0].Children[0]
			element.RepetitionType = format.FieldRepetitionTypePtr(format.FieldRepetitionType_REPEATED)
			list.Children[0] = element
		}
		typeStr, err := goStructNode{SchemaNode: *root}.String()
		require.NoError(t, err)
		formatted, err := goformat.Source([]byte(typeStr))
		require.NoError(t, err)
		typeStr = string(formatted)

		expected, _ := os.ReadFile("../testdata/golden/schema-gostruct-list-go.txt")
		// golden file has prefix of "type <root node name>"
		prefix := fmt.Sprintf("type %s ", root.InNamePath[0])
		require.Equal(t, string(expected), prefix+typeStr+"\n")
	})
}

func TestGoStructMapKeys(t *testing.T) {
	for _, fixture := range []string{"map-key-types", "struct-map-keys"} {
		t.Run(fixture, func(t *testing.T) {
			pr, err := pio.NewParquetFileReader(t.Context(), "../testdata/"+fixture+".parquet", pio.ReadOption{})
			require.NoError(t, err)
			defer func() { _ = pr.PFile.Close() }()
			root, err := NewSchemaTree(t.Context(), pr, SchemaOption{})
			require.NoError(t, err)
			src, err := goStructNode{SchemaNode: *root}.String()
			require.NoError(t, err)
			_, err = types.Eval(token.NewFileSet(), nil, token.NoPos, src)
			require.NoError(t, err)
			require.Contains(t, src, "map[struct {")
			require.Contains(t, src, "keytype=STRUCT")
		})
	}
}

func TestGoStructMapKeyShapes(t *testing.T) {
	pr, err := pio.NewParquetFileReader(t.Context(), "../testdata/map-key-types.parquet", pio.ReadOption{})
	require.NoError(t, err)
	defer func() { _ = pr.PFile.Close() }()
	root, err := NewSchemaTree(t.Context(), pr, SchemaOption{})
	require.NoError(t, err)
	field := func(parent *SchemaNode, name string) *SchemaNode {
		t.Helper()
		for _, child := range parent.Children {
			if child.Name == name {
				return child
			}
		}
		t.Fatalf("missing field %q under %q", name, parent.Name)
		return nil
	}
	for _, tc := range []struct {
		name, column  string
		repetition    format.FieldRepetitionType
		list, variant bool
		want, wantErr string
	}{
		{name: "optional scalar key", column: "string_key", repetition: format.FieldRepetitionType_OPTIONAL, want: "map[string]int32"},
		{name: "required member", column: "struct_key", repetition: format.FieldRepetitionType_REQUIRED, want: "X int32"},
		{name: "required variant", column: "struct_key", repetition: format.FieldRepetitionType_REQUIRED, variant: true, wantErr: "VARIANT MAP key field [Parquet_go_root.Struct_key.Key_value.Key.X] can hold a non-comparable Go value"},
		{name: "optional variant", column: "struct_key", repetition: format.FieldRepetitionType_OPTIONAL, variant: true, wantErr: "VARIANT MAP key field [Parquet_go_root.Struct_key.Key_value.Key.X] can hold a non-comparable Go value"},
		{name: "optional member", column: "struct_key", repetition: format.FieldRepetitionType_OPTIONAL, wantErr: "OPTIONAL MAP key field [Parquet_go_root.Struct_key.Key_value.Key.X] would compare by pointer address in Go"},
		{name: "optional list", column: "struct_key", repetition: format.FieldRepetitionType_OPTIONAL, list: true, wantErr: "OPTIONAL MAP key field [Parquet_go_root.Struct_key.Key_value.Key.X] would compare by pointer address in Go"},
		{name: "repeated member", column: "struct_key", repetition: format.FieldRepetitionType_REPEATED, wantErr: "MAP key field [Parquet_go_root.Struct_key.Key_value.Key.X] is not comparable in Go"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := field(root, tc.column).cloneForRendering()
			target := field(field(column, "key_value"), "key")
			if tc.column == "struct_key" {
				target = field(target, "x")
			}
			if tc.variant {
				target.Type = nil
				target.LogicalType = &format.LogicalType{VARIANT: format.NewVariantType()}
			}
			if tc.list {
				element := target.cloneForRendering()
				element.RepetitionType = new(format.FieldRepetitionType_REPEATED)
				target.Children = []*SchemaNode{element}
				target.Type = nil
				target.ConvertedType = new(format.ConvertedType_LIST)
			}
			target.RepetitionType = &tc.repetition
			got, err := goStructNode{SchemaNode: *column}.String()
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Contains(t, got, tc.want)
		})
	}
}

func TestGoStructVariant(t *testing.T) {
	pr, err := pio.NewParquetFileReader(t.Context(), "../testdata/variant-layouts.parquet", pio.ReadOption{})
	require.NoError(t, err)
	defer func() { _ = pr.PFile.Close() }()
	root, err := NewSchemaTree(t.Context(), pr, SchemaOption{})
	require.NoError(t, err)
	src, err := goStructNode{SchemaNode: *root}.String()
	require.NoError(t, err)
	_, err = types.Eval(token.NewFileSet(), nil, token.NoPos, src)
	require.NoError(t, err)

	// A pointer tells an absent VARIANT from a present null, and marks a LIST element or MAP value OPTIONAL.
	for _, want := range []string{"Optional *any ", "V *any ", "List *[]*any ", "Map *map[string]*any "} {
		require.Contains(t, src, want)
	}
}

func TestGoStructBinaryTypes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		physical  format.Type
		converted *format.ConvertedType
		logical   *format.LogicalType
		key       bool
		want      string
	}{
		{"binary", format.Type_BYTE_ARRAY, nil, nil, false, "[]byte"},
		{"fixed", format.Type_FIXED_LEN_BYTE_ARRAY, nil, nil, false, "[]byte"},
		{"int96", format.Type_INT96, nil, nil, false, "[]byte"},
		{"binary key", format.Type_BYTE_ARRAY, nil, nil, true, "string"},
		{"fixed key", format.Type_FIXED_LEN_BYTE_ARRAY, nil, nil, true, "string"},
		{"int96 key", format.Type_INT96, nil, nil, true, "string"},
		{"utf8", format.Type_BYTE_ARRAY, new(format.ConvertedType_UTF8), nil, false, "string"},
		{"enum", format.Type_BYTE_ARRAY, new(format.ConvertedType_ENUM), nil, false, "string"},
		{"json", format.Type_BYTE_ARRAY, new(format.ConvertedType_JSON), nil, false, "string"},
		{"bson", format.Type_BYTE_ARRAY, new(format.ConvertedType_BSON), nil, false, "[]byte"},
		{"logical string", format.Type_BYTE_ARRAY, nil, &format.LogicalType{STRING: &format.StringType{}}, false, "string"},
		{"logical enum", format.Type_BYTE_ARRAY, nil, &format.LogicalType{ENUM: &format.EnumType{}}, false, "string"},
		{"logical json", format.Type_BYTE_ARRAY, nil, &format.LogicalType{JSON: &format.JsonType{}}, false, "string"},
		{"logical bson", format.Type_BYTE_ARRAY, nil, &format.LogicalType{BSON: &format.BsonType{}}, false, "[]byte"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := goStructNode{requireComparable: tc.key}
			node.Type, node.ConvertedType, node.LogicalType = &tc.physical, tc.converted, tc.logical
			got, err := node.String()
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestGoStructReadLayouts(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"repeated-root", "type Parquet_go_root struct {"},
		{"list-map-layout", "Legacy struct {\nList []struct {\nElement []int32"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr, err := pio.NewParquetFileReader(t.Context(), "../testdata/"+tc.name+".parquet", pio.ReadOption{})
			require.NoError(t, err)
			defer pio.CloseParquetFileReader(pr)
			root, err := NewSchemaTree(t.Context(), pr, SchemaOption{})
			require.NoError(t, err)
			before := root.JSONSchema()
			src, err := root.GoStruct(false)
			require.NoError(t, err)
			require.Contains(t, src, tc.want)
			require.Equal(t, before, root.JSONSchema())
		})
	}
}
