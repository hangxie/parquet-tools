package main

import (
	"context"
	"log"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

type Shoe struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func main() {
	fw, err := local.NewLocalFileWriter("crc32.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Shoe),
		writer.WithNP(4),
		writer.WithCompressionCodec(parquet.CompressionCodec_GZIP),
		writer.WithDataPageVersion(2),
		writer.WithWriteCRC(true),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	if err := pw.WriteWithContext(context.Background(), Shoe{"nike", "air_griffey"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err := pw.WriteWithContext(context.Background(), Shoe{"fila", "grant_hill_2"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err := pw.WriteWithContext(context.Background(), Shoe{"steph_curry", "curry7"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err = pw.WriteStopWithContext(context.Background()); err != nil {
		log.Fatalln("WriteStop error", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
