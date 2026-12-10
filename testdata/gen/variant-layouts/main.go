package main

import (
	"context"
	"log"

	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

type Group struct {
	V *any `parquet:"name=v, type=VARIANT, logicaltype=VARIANT, repetitiontype=OPTIONAL"`
}

// Row puts VARIANT where a reader has to tell an absent value from a present null.
type Row struct {
	ID       int32            `parquet:"name=id, type=INT32"`
	Optional *any             `parquet:"name=optional, type=VARIANT, logicaltype=VARIANT, repetitiontype=OPTIONAL"`
	Group    *Group           `parquet:"name=group, repetitiontype=OPTIONAL"`
	List     *[]*any          `parquet:"name=list, type=LIST, repetitiontype=OPTIONAL, valuetype=VARIANT, valuelogicaltype=VARIANT"`
	Map      *map[string]*any `parquet:"name=map, type=MAP, repetitiontype=OPTIONAL, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT, valuelogicaltype=VARIANT"`
}

func main() {
	fw, err := local.NewLocalFileWriter("variant-layouts.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Row), writer.WithNP(1))
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	rows := []Row{
		{
			ID:       1,
			Optional: toPtr[any](map[string]any{"a": int64(1)}),
			Group:    &Group{V: toPtr[any](map[string]any{"b": []any{int64(1), int64(2)}})},
			List:     &[]*any{toPtr[any](map[string]any{"x": int64(1)}), toPtr[any]("s"), nil},
			Map:      &map[string]*any{"k": toPtr[any](map[string]any{"y": true})},
		},
		// Every field absent.
		{ID: 2},
		// Present but empty: a group without its VARIANT, an empty LIST and MAP.
		{ID: 3, Group: &Group{}, List: &[]*any{}, Map: &map[string]*any{}},
		// Present VARIANTs that encode null, beside an absent LIST element. cat prints both as null.
		{
			ID:       4,
			Optional: toPtr[any](nil),
			Group:    &Group{V: toPtr[any](nil)},
			List:     &[]*any{nil, toPtr[any](nil)},
			Map:      &map[string]*any{"null": toPtr[any](nil)},
		},
		// An absent MAP value, in its own row since a writer may reorder MAP entries.
		{ID: 5, Map: &map[string]*any{"absent": nil}},
	}
	for _, row := range rows {
		if err = pw.WriteWithContext(context.Background(), row); err != nil {
			log.Fatalln("Write error", err)
		}
	}
	if err = pw.WriteStopWithContext(context.Background()); err != nil {
		log.Fatalln("WriteStop error", err)
	}
	if err = fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}

func toPtr[T any](val T) *T {
	return &val
}
