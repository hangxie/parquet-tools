package io

import (
	"testing"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"
)

// testFileSchemaHandler builds a handler the way a reader does, from file names that differ from their Go names.
func testFileSchemaHandler(t *testing.T) *parquet.SchemaHandler {
	t.Helper()
	handler, err := parquet.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: "root", NumChildren: new(int32(2))},
		{Name: "parent", NumChildren: new(int32(1)), RepetitionType: new(format.FieldRepetitionType_OPTIONAL)},
		{Name: "child", Type: new(format.Type_INT64), RepetitionType: new(format.FieldRepetitionType_REQUIRED)},
		{Name: "other", Type: new(format.Type_INT32), RepetitionType: new(format.FieldRepetitionType_REQUIRED)},
	})
	require.NoError(t, err)
	return handler
}

func TestKeyColumnPath(t *testing.T) {
	require.Equal(t, parquet.ColumnPath{"a.b", "c"}, keyColumnPath(NormalizeFieldPath("a.b/c", "/")))
	require.Equal(t, parquet.ColumnPath{"a"}, keyColumnPath(NormalizeFieldPath("a", "")))
}

func TestInNamePaths(t *testing.T) {
	handler := testFileSchemaHandler(t)
	testCases := map[string]struct {
		handler *parquet.SchemaHandler
		want    [][]string
		errMsg  string
	}{
		"nil":      {handler: nil},
		"empty":    {handler: &parquet.SchemaHandler{}},
		"no-names": {handler: &parquet.SchemaHandler{SchemaElements: handler.SchemaElements}, errMsg: "index 0"},
		"nested": {
			handler: handler,
			want:    [][]string{{"Root"}, {"Root", "Parent"}, {"Root", "Parent", "Child"}, {"Root", "Other"}},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			paths, err := InNamePaths(tc.handler)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, paths)
		})
	}
}

func TestInternalFooter(t *testing.T) {
	handler := testFileSchemaHandler(t)
	fileFooter := func() *format.FileMetaData {
		schema := make([]*format.SchemaElement, len(handler.SchemaElements))
		for i, element := range handler.SchemaElements {
			copied := *element
			schema[i] = &copied
		}
		return &format.FileMetaData{
			Schema: schema,
			RowGroups: []*format.RowGroup{nil, {Columns: []*format.ColumnChunk{
				{MetaData: &format.ColumnMetaData{PathInSchema: []string{"parent", "child"}}},
				{},
			}}},
		}
	}

	t.Run("renames", func(t *testing.T) {
		footer := fileFooter()
		footer.Schema[3] = nil
		got, err := internalFooter(footer, handler)
		require.NoError(t, err)
		require.Equal(t, "Root", got.Schema[0].Name)
		require.Equal(t, "Parent", got.Schema[1].Name)
		require.Equal(t, "Child", got.Schema[2].Name)
		require.Nil(t, got.Schema[3])
		require.Nil(t, got.RowGroups[0])
		require.Equal(t, []string{"Parent", "Child"}, got.RowGroups[1].Columns[0].MetaData.PathInSchema)
		require.Same(t, footer.RowGroups[1].Columns[1], got.RowGroups[1].Columns[1])
		// The footer the reader holds keeps its file names.
		require.Equal(t, "parent", footer.Schema[1].Name)
		require.Equal(t, []string{"parent", "child"}, footer.RowGroups[1].Columns[0].MetaData.PathInSchema)
	})

	testCases := map[string]struct {
		footer  func() *format.FileMetaData
		handler *parquet.SchemaHandler
		errMsg  string
	}{
		"nil-footer":  {footer: func() *format.FileMetaData { return nil }, handler: handler},
		"nil-handler": {footer: fileFooter},
		"element-count": {footer: func() *format.FileMetaData {
			footer := fileFooter()
			footer.Schema = footer.Schema[:3]
			return footer
		}, handler: handler, errMsg: "footer has 3 schema elements for 4 in the schema"},
		"no-names": {
			footer:  fileFooter,
			handler: &parquet.SchemaHandler{SchemaElements: handler.SchemaElements},
			errMsg:  "missing schema information at index 0",
		},
		"chunk-count": {footer: func() *format.FileMetaData {
			footer := fileFooter()
			footer.RowGroups[1].Columns = footer.RowGroups[1].Columns[:1]
			return footer
		}, handler: handler, errMsg: "row group 1 has 1 column chunks for 2 leaf columns"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			footer := tc.footer()
			got, err := internalFooter(footer, tc.handler)
			if tc.errMsg != "" {
				require.Nil(t, got)
				require.EqualError(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Same(t, footer, got)
		})
	}
}
