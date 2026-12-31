package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// LIST and MAP layouts that are valid per the spec but differ from what
// parquet-go writes: alternate wrapper names, logical-type-only annotations,
// and a repeated group that is the element itself.

type Bag struct {
	ArrayElement *string `parquet:"name=array_element, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
}

// Athena's three-level LIST naming.
type AthenaList struct {
	Bag []Bag `parquet:"name=bag, repetitiontype=REPEATED"`
}

type ElementGroup struct {
	Element []int32 `parquet:"name=element, type=INT32, repetitiontype=REPEATED"`
}

// The repeated group's only field is repeated, so the group is the element.
type LegacyList struct {
	List []ElementGroup `parquet:"name=list, repetitiontype=REPEATED"`
}

type Entry struct {
	Key   string `parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`
	Value int32  `parquet:"name=value, type=INT32"`
}

// MAP whose repeated group is named entries instead of key_value.
type EntriesMap struct {
	Entries []Entry `parquet:"name=entries, repetitiontype=REPEATED"`
}

type Row struct {
	Athena         AthenaList       `parquet:"name=athena"`
	AthenaLogical  AthenaList       `parquet:"name=athena_logical"`
	LogicalList    []int32          `parquet:"name=logical_list, type=LIST, valuetype=INT32"`
	LogicalMap     map[string]int32 `parquet:"name=logical_map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	Legacy         LegacyList       `parquet:"name=legacy"`
	EntriesMap     EntriesMap       `parquet:"name=entries_map"`
	EntriesLogical EntriesMap       `parquet:"name=entries_logical"`
}

func str(s string) *string { return &s }

var rows = []Row{
	{
		Athena:         AthenaList{Bag: []Bag{{str("a")}, {nil}, {str("b")}}},
		AthenaLogical:  AthenaList{Bag: []Bag{{str("c")}}},
		LogicalList:    []int32{1, 2, 3},
		LogicalMap:     map[string]int32{"x": 1},
		Legacy:         LegacyList{List: []ElementGroup{{Element: []int32{1, 2}}, {Element: []int32{3}}}},
		EntriesMap:     EntriesMap{Entries: []Entry{{"x", 42}}},
		EntriesLogical: EntriesMap{Entries: []Entry{{"x", 42}}},
	},
	{
		Athena:         AthenaList{},
		AthenaLogical:  AthenaList{Bag: []Bag{{str("d")}, {str("e")}}},
		LogicalList:    []int32{},
		LogicalMap:     map[string]int32{"y": 2, "z": 3},
		Legacy:         LegacyList{List: []ElementGroup{{}}},
		EntriesMap:     EntriesMap{},
		EntriesLogical: EntriesMap{Entries: []Entry{{"y", 1}, {"z", 2}}},
	},
}

func main() {
	const name = "list-map-layout.parquet"
	err := write(name)
	if err == nil {
		err = patchSchema(name, annotate)
	}
	if err != nil {
		fmt.Println("write error:", err)
		os.Exit(1)
	}
}

func write(name string) (err error) {
	fw, err := os.Create(name)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, fw.Close()) }()
	pw, err := parquet.NewWriter[Row](context.Background(), fw,
		parquet.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
	)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := pw.Write(context.Background(), row); err != nil {
			return err
		}
	}
	return pw.CloseContext(context.Background())
}

// Levels already match the target layouts, so only the annotations change.
func annotate(schema []*format.SchemaElement) {
	listType, mapType := format.ConvertedType_LIST, format.ConvertedType_MAP
	for _, element := range schema {
		switch element.Name {
		case "athena", "legacy":
			element.ConvertedType = &listType
			element.LogicalType = &format.LogicalType{LIST: format.NewListType()}
		case "athena_logical":
			element.LogicalType = &format.LogicalType{LIST: format.NewListType()}
		case "logical_list":
			element.ConvertedType = nil
			element.LogicalType = &format.LogicalType{LIST: format.NewListType()}
		case "entries_map":
			element.ConvertedType = &mapType
			element.LogicalType = &format.LogicalType{MAP: format.NewMapType()}
		case "logical_map", "entries_logical":
			element.ConvertedType = nil
			element.LogicalType = &format.LogicalType{MAP: format.NewMapType()}
		}
	}
}

// patchSchema rewrites the footer of the file at path, since a writer's Footer() is a copy that closing ignores.
func patchSchema(path string, patch func([]*format.SchemaElement)) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	footerStart := len(data) - 8 - int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	in := thrift.NewTMemoryBuffer()
	if _, err := in.Write(data[footerStart : len(data)-8]); err != nil {
		return err
	}
	footer := format.NewFileMetaData()
	if err := footer.Read(context.Background(), thrift.NewTCompactProtocolConf(in, &thrift.TConfiguration{})); err != nil {
		return err
	}
	patch(footer.Schema)
	out := thrift.NewTMemoryBuffer()
	if err := footer.Write(context.Background(), thrift.NewTCompactProtocolConf(out, &thrift.TConfiguration{})); err != nil {
		return err
	}
	result := append(data[:footerStart:footerStart], out.Bytes()...)
	result = binary.LittleEndian.AppendUint32(result, uint32(out.Len()))
	return os.WriteFile(path, append(result, "PAR1"...), 0o644)
}
