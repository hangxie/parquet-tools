package main

import (
	"context"
	"log"
	"os"
	"slices"
	"strconv"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type NestedStruct struct {
	Str string `parquet:"name=str, type=BYTE_ARRAY, convertedtype=UTF8"`
	Int int32  `parquet:"name=int, type=INT32"`
}

type ListTypes struct {
	ListOfStruct []NestedStruct `parquet:"name=list_of_struct, type=LIST"`
	ListOfString []string       `parquet:"name=list_of_string, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
}

func main() {
	fw, err := os.Create("gostruct-list.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[ListTypes](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithRowGroupSize(128*1024*1024),
		parquet.WithPageSize(8*1024),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}
	for i := range 3 {
		value := ListTypes{
			ListOfStruct: slices.Repeat([]NestedStruct{{
				Str: strconv.FormatInt(int64(i*10), 10),
				Int: int32(i * 10),
			}}, i),
			ListOfString: slices.Repeat([]string{strconv.FormatInt(int64(i), 10)}, i),
		}

		if err = pw.Write(context.Background(), value); err != nil {
			log.Fatalln("Write error", err)
		}
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		log.Fatalln("close parquet writer", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
