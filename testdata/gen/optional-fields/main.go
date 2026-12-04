package main

import (
	"context"
	"log"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/types"
	"github.com/hangxie/parquet-go/v3/writer"
)

type SubStruct struct {
	Foo string `parquet:"name=foo, type=BYTE_ARRAY, convertedType=UTF8"`
}

type Row struct {
	Field1 *[]string          `parquet:"name=field1, type=LIST, repetitionType=OPTIONAL, valueType=BYTE_ARRAY, valueConvertedType=UTF8"`
	Field2 *map[string]string `parquet:"name=field2, type=MAP, repetitionType=OPTIONAL, keyType=BYTE_ARRAY, keyConvertedType=UTF8, valueType=BYTE_ARRAY, valueConvertedType=UTF8"`
	Field3 *SubStruct         `parquet:"name=field3, type=STRUCT, repetitionType=OPTIONAL"`
	Field4 *string            `parquet:"name=field4, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12, repetitiontype=OPTIONAL"`
}

func main() {
	fw, err := local.NewLocalFileWriter("optional-fields.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Row),
		writer.WithNP(4),
		writer.WithCompressionCodec(parquet.CompressionCodec_GZIP),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	rows := []Row{
		{nil, nil, nil, nil},
		{
			Field1: toPtr([]string{"val1", "val2"}),
			Field2: toPtr(map[string]string{"val1": "val2"}),
			Field3: toPtr(SubStruct{Foo: "bar"}),
			Field4: toPtr(types.StrIntToBinary("123", "BigEndian", 12, true)),
		},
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
