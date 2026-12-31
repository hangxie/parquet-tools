package main

import (
	"context"
	"errors"
	"fmt"
	"os"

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

func write(name string, annotate func(*format.SchemaElement)) (err error) {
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
	// Two-level levels match the unannotated nesting, so only the footer differs.
	group := *pw.Footer().Schema[1]
	annotate(&group)
	pw.Footer().Schema[1] = &group
	return pw.CloseContext(context.Background())
}
