package main

import (
	"context"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type SubStruct struct {
	Foo string `parquet:"name=foo, type=BYTE_ARRAY, convertedType=UTF8"`
}

type Row struct {
	Field1 *[]string          `parquet:"name=field1, type=LIST, repetitionType=OPTIONAL, valueType=BYTE_ARRAY, valueConvertedType=UTF8"`
	Field2 *map[string]string `parquet:"name=field2, type=MAP, repetitionType=OPTIONAL, keyType=BYTE_ARRAY, keyConvertedType=UTF8, valueType=BYTE_ARRAY, valueConvertedType=UTF8"`
	Field3 *SubStruct         `parquet:"name=field3, type=STRUCT, repetitionType=OPTIONAL"`
	Field4 *[]byte            `parquet:"name=field4, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12, repetitiontype=OPTIONAL"`
}

func main() {
	fw, err := os.Create("optional-fields.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[Row](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithCompressionCodec(format.CompressionCodec_GZIP),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	decimal, err := parquet.StrIntToBinary("123", "BigEndian", 12, true)
	if err != nil {
		log.Fatal(err)
	}
	rows := []Row{
		{nil, nil, nil, nil},
		{
			Field1: toPtr([]string{"val1", "val2"}),
			Field2: toPtr(map[string]string{"val1": "val2"}),
			Field3: toPtr(SubStruct{Foo: "bar"}),
			Field4: &decimal,
		},
	}
	for _, row := range rows {
		if err = pw.Write(context.Background(), row); err != nil {
			log.Fatalln("Write error", err)
		}
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		log.Fatalln("close parquet writer", err)
	}
	if err = fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}

func toPtr[T any](val T) *T {
	return &val
}
