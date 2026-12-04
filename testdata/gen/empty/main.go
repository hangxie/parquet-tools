package main

import (
	"context"
	"log"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

type Dummy struct {
	Dummy int32 `parquet:"name=dummy, type=INT32"`
}

func main() {
	fw, err := local.NewLocalFileWriter("empty.parquet")
	if err != nil {
		log.Fatalln("Can't create file", err)
	}
	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Dummy),
		writer.WithNP(4),
		writer.WithCompressionCodec(parquet.CompressionCodec_UNCOMPRESSED),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}
	if err = pw.WriteStopWithContext(context.Background()); err != nil {
		log.Fatalln("WriteStop error", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
