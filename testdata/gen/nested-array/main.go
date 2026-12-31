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

// Repeated group and leaf both named array: without a LIST annotation this is a
// plain nested list, with one it is a parquet-mr two-level list.

type Inner struct {
	Array []int32 `parquet:"name=array, type=INT32, repetitiontype=REPEATED"`
}

type Row struct {
	Array []Inner `parquet:"name=array, repetitiontype=REPEATED"`
}

var rows = []Row{
	{Array: []Inner{{Array: []int32{1, 2}}, {Array: []int32{3, 4}}}},
	{Array: []Inner{{Array: []int32{5}}, {}, {Array: []int32{6, 7, 8}}}},
}

func main() {
	fixtures := []struct {
		name     string
		annotate func(*format.SchemaElement)
	}{
		{"nested-array.parquet", func(*format.SchemaElement) {}},
		// Logical type only, no converted type, as some newer writers emit.
		{"nested-array-logical-list.parquet", func(e *format.SchemaElement) {
			e.LogicalType = &format.LogicalType{LIST: format.NewListType()}
		}},
	}
	for _, f := range fixtures {
		if err := write(f.name, f.annotate); err != nil {
			fmt.Println("write error:", err)
			os.Exit(1)
		}
	}
}

func write(name string, annotate func(*format.SchemaElement)) error {
	if err := writeRows(name); err != nil {
		return err
	}
	// Two-level levels match the unannotated nesting, so only the footer differs.
	return patchSchema(name, func(schema []*format.SchemaElement) { annotate(schema[1]) })
}

func writeRows(name string) (err error) {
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
