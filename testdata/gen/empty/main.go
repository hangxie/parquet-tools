package main

import (
	"context"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type Dummy struct {
	Dummy int32 `parquet:"name=dummy, type=INT32"`
}

func main() {
	fw, err := os.Create("empty.parquet")
	if err != nil {
		log.Fatalln("Can't create file", err)
	}
	pw, err := parquet.NewWriter[Dummy](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		log.Fatalln("close parquet writer", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
