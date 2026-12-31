package schema

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"

	pio "github.com/hangxie/parquet-tools/io"
)

func TestJSONSchemaNode(t *testing.T) {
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

	schema := jsonSchemaNode{*schemaRoot}.Schema()
	require.NoError(t, err)

	actual, _ := json.MarshalIndent(schema, "", "  ")
	expected, _ := os.ReadFile("../testdata/golden/schema-all-types-json.json")
	require.Equal(t, string(expected), string(actual)+"\n")
}

func TestNormalizeMapForRenderingRejectsInvalidLayer(t *testing.T) {
	mapType := format.ConvertedType_MAP
	listType := format.ConvertedType_LIST
	node := jsonSchemaNode{SchemaNode{SchemaElement: format.SchemaElement{ConvertedType: &mapType}, Children: []*SchemaNode{
		{
			SchemaElement: format.SchemaElement{ConvertedType: &listType},
			Children:      []*SchemaNode{{}, {}},
		},
	}}}
	originalChild := node.Children[0]

	node.normalizeMapForRendering()

	require.Same(t, originalChild, node.Children[0])
}

func TestJSONSchemaLegacyNestedListIsValidForWriter(t *testing.T) {
	pr, err := pio.NewParquetFileReader(context.Background(), "../testdata/old-style-list.parquet", pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(pr)

	root, err := NewSchemaTree(context.Background(), pr, SchemaOption{})
	require.NoError(t, err)

	schemaJSON := root.JSONSchema()
	require.Contains(t, schemaJSON, `"Tag":"name=a, inname=A, type=LIST"`)
	require.Contains(t, schemaJSON, `"Tag":"name=array, inname=Element, type=LIST"`)
	require.Contains(t, schemaJSON, `"Tag":"name=array, inname=Element, type=INT32, encoding=PLAIN, compression=UNCOMPRESSED"`)
}
