package main

import (
	"context"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type Shoe struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func main() {
	fw, err := os.Create("crc32.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[Shoe](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithCompressionCodec(format.CompressionCodec_GZIP),
		parquet.WithDataPageVersion(2),
		parquet.WithWriteCRC(true),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	if err := pw.Write(context.Background(), Shoe{"nike", "air_griffey"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err := pw.Write(context.Background(), Shoe{"fila", "grant_hill_2"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err := pw.Write(context.Background(), Shoe{"steph_curry", "curry7"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		log.Fatalln("close parquet writer", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
