package main

import (
	"context"
	"log"
	"os"
	"strconv"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

type Something struct {
	Brand string `parquet:"name=brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	Name  string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func main() {
	fw, err := os.Create("row-group.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[Something](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithRowGroupSize(256),
		parquet.WithPageSize(32),
		parquet.WithCompressionCodec(format.CompressionCodec_GZIP),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	for i := range 20 {
		if err := pw.Write(context.Background(), Something{"the brand is: " + strconv.Itoa(i), "the name is: " + strconv.Itoa(i)}); err != nil {
			log.Fatalln("Write error", err)
		}
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		log.Fatalln("WriteStop error", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
