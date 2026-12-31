package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type AllTypes struct {
	Utf8  string  `parquet:"name=Utf8, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Int96 *[]byte `parquet:"name=Int96, type=INT96"`
}

func main() {
	fw, err := os.Create("int96-nil-min-max.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[AllTypes](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithCompressionCodec(format.CompressionCodec_ZSTD),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	for i := range 10 {
		value := AllTypes{
			Int96: nil,
			Utf8:  fmt.Sprintf("UTF8-%d", i),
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
