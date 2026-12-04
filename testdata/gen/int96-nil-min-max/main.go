package main

import (
	"context"
	"fmt"
	"log"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

type AllTypes struct {
	Utf8  string  `parquet:"name=Utf8, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	Int96 *string `parquet:"name=Int96, type=INT96"`
}

func main() {
	fw, err := local.NewLocalFileWriter("int96-nil-min-max.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(AllTypes),
		writer.WithNP(4),
		writer.WithCompressionCodec(parquet.CompressionCodec_ZSTD),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	for i := range 10 {
		value := AllTypes{
			Int96: nil,
			Utf8:  fmt.Sprintf("UTF8-%d", i),
		}
		if err = pw.WriteWithContext(context.Background(), value); err != nil {
			log.Fatalln("Write error", err)
		}
	}
	if err = pw.WriteStopWithContext(context.Background()); err != nil {
		log.Fatalln("WriteStop error", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
