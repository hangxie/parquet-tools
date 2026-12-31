package io

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/parquet-tools/parquet-go"
	"github.com/stretchr/testify/require"
)

func TestLegacyListUnwrapHelpers(t *testing.T) {
	require.False(t, typeNeedsLegacyListUnwrap(nil, reflect.TypeFor[int]()))
	require.False(t, typeNeedsLegacyListUnwrap(&parquet.SchemaHandler{}, nil))
	require.Nil(t, unwrapLegacyLists(nil, nil))
	require.Equal(t, 42, unwrapLegacyLists(nil, 42))

	schemaJSON := `{
		"Tag": "name=root, inname=Root",
		"Fields": [
			{
				"Tag": "name=plain, inname=Plain, type=INT32"
			},
			{
				"Tag": "name=bytes, inname=Bytes, type=BYTE_ARRAY"
			},
			{
				"Tag": "name=std_list, inname=StdList, type=LIST",
				"Fields": [{"Tag": "name=element, inname=Element, type=INT32"}]
			},
			{
				"Tag": "name=legacy, inname=Legacy, type=LIST, repetitiontype=OPTIONAL",
				"Fields": [
					{
						"Tag": "name=element, inname=Element",
						"Fields": [{"Tag": "name=element, inname=Element, type=INT32, repetitiontype=REPEATED"}]
					}
				]
			},
			{
				"Tag": "name=nested, inname=Nested, type=LIST",
				"Fields": [
					{
						"Tag": "name=element, inname=Element, type=LIST",
						"Fields": [{"Tag": "name=element, inname=Element, type=INT32"}]
					}
				]
			},
			{
				"Tag": "name=by_key, inname=ByKey, type=MAP",
				"Fields": [
					{"Tag": "name=key, inname=Key, type=BYTE_ARRAY, convertedtype=UTF8"},
					{
						"Tag": "name=value, inname=Value, type=LIST, repetitiontype=OPTIONAL",
						"Fields": [{"Tag": "name=element, inname=Element, type=INT32"}]
					}
				]
			},
			{
				"Tag": "name=rep_group, inname=RepGroup, repetitiontype=REPEATED",
				"Fields": [
					{
						"Tag": "name=inner, inname=Inner, type=LIST",
						"Fields": [{"Tag": "name=element, inname=Element, type=INT32"}]
					}
				]
			}
		]
	}`
	sh, err := parquet.NewSchemaHandlerFromJSON(schemaJSON)
	require.NoError(t, err)

	type elemGroup struct {
		Element []int32
	}
	type legacyGroup struct {
		List []elemGroup
	}
	type scalarLegacy struct {
		Array []int32
	}
	type nestedLegacy struct {
		Array []scalarLegacy
	}
	type repItem struct {
		Inner scalarLegacy
	}
	type retypeElem struct {
		Element any
	}
	type retypeList struct {
		List []retypeElem
	}
	type normalRow struct {
		Plain   int32
		Bytes   []byte
		StdList []int32
		ByKey   map[string][]int32
	}
	type retypeRow struct {
		StdList retypeList
	}
	type nonMapRow struct {
		ByKey int32
	}
	type nonSliceListRow struct {
		StdList int32
	}
	type legacyRow struct {
		unexported int
		Extra      int
		Plain      int32
		Bytes      []byte
		StdList    []int32
		Legacy     *legacyGroup
		Nested     nestedLegacy
		ByKey      map[string]*scalarLegacy
		RepGroup   []repItem
	}

	require.False(t, typeNeedsLegacyListUnwrap(sh, reflect.TypeFor[normalRow]()))
	require.False(t, typeNeedsLegacyListUnwrap(sh, reflect.TypeFor[retypeRow]()))
	require.False(t, typeNeedsLegacyListUnwrap(sh, reflect.TypeFor[nonMapRow]()))
	require.False(t, typeNeedsLegacyListUnwrap(sh, reflect.TypeFor[nonSliceListRow]()))
	require.True(t, typeNeedsLegacyListUnwrap(sh, reflect.TypeFor[legacyRow]()))

	// Struct with a 3-level wrapper around a group element that itself has an Element field.
	type threeLevelGroupElem struct {
		Element elemGroup
	}
	type threeLevelGroupList struct {
		List []threeLevelGroupElem
	}
	type threeLevelGroupRow struct {
		Legacy threeLevelGroupList
	}
	require.False(t, typeNeedsLegacyListUnwrap(sh, reflect.TypeFor[threeLevelGroupRow]()))

	// Verify adaptLegacyListValue handles pointers, nested legacy lists, maps (including nil values and nil map),
	// repeated groups, unexported fields, and extra fields.
	row := legacyRow{
		unexported: 1,
		Extra:      2,
		Plain:      7,
		Bytes:      []byte("hi"),
		StdList:    []int32{1, 2},
		Legacy:     &legacyGroup{List: []elemGroup{{Element: []int32{3, 4}}}},
		Nested:     nestedLegacy{Array: []scalarLegacy{{Array: []int32{5}}, {Array: []int32{}}}},
		ByKey:      map[string]*scalarLegacy{"a": {Array: []int32{6}}, "b": nil},
		RepGroup:   []repItem{{Inner: scalarLegacy{Array: []int32{8}}}},
	}
	adapted, ok := unwrapLegacyLists(sh, row).(map[string]any)
	require.True(t, ok)
	require.Equal(t, int32(7), adapted["Plain"])
	require.Equal(t, []byte("hi"), adapted["Bytes"])
	require.Equal(t, []int32{1, 2}, adapted["StdList"])
	require.Equal(t, []elemGroup{{Element: []int32{3, 4}}}, adapted["Legacy"])
	require.Equal(t, []any{[]int32{5}, []int32{}}, adapted["Nested"])
	require.Equal(t, map[string]any{"a": []int32{6}, "b": nil}, adapted["ByKey"])
	require.Equal(t, []any{map[string]any{"Inner": []int32{8}}}, adapted["RepGroup"])
	require.NotContains(t, adapted, "Extra")

	// Nil optional legacy list and nil map.
	nilRow := legacyRow{Plain: 9}
	adaptedNil, ok := unwrapLegacyLists(sh, &nilRow).(map[string]any)
	require.True(t, ok)
	require.Nil(t, adaptedNil["Legacy"])
	require.Nil(t, adaptedNil["ByKey"])

	// Indexes outside the schema name no LIST or MAP.
	_, _, ok = isThreeLevelList(newLegacySchema(sh), int32(len(sh.SchemaElements)))
	require.False(t, ok)
	_, _, ok = isTwoFieldMap(newLegacySchema(sh), noElement)
	require.False(t, ok)

	// Invalid / nil interface edge cases.
	require.Nil(t, adaptLegacyListValue(newLegacySchema(sh), 0, reflect.Value{}))
	var iface any
	require.Nil(t, adaptLegacyListValue(newLegacySchema(sh), 0, reflect.ValueOf(&iface).Elem()))
	iface = &nilRow
	require.IsType(t, map[string]any{}, adaptLegacyListValue(newLegacySchema(sh), 0, reflect.ValueOf(&iface).Elem()))

	// Round-trip through GenericWriter to verify Parquet write and read back.
	outPath := filepath.Join(t.TempDir(), "legacy-unwrap.parquet")
	pw, err := NewGenericWriter(context.Background(), outPath, WriteOption{
		CompressionCodec: "UNCOMPRESSED",
		DataPageVersion:  2,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}, schemaJSON)
	require.NoError(t, err)
	require.NoError(t, pw.Write(context.Background(), row))
	require.NoError(t, pw.Write(context.Background(), nilRow))
	require.NoError(t, FinishWrite(context.Background(), pw, outPath))

	pr, err := NewParquetFileReader(context.Background(), outPath, ReadOption{})
	require.NoError(t, err)
	defer CloseParquetFileReader(pr)
	require.Equal(t, int64(2), pr.NumRows())
}
