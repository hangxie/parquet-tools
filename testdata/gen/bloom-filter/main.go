package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type BloomFilterData struct {
	ID       int64   `parquet:"name=ID, type=INT64, bloomfilter=true"`
	Name     string  `parquet:"name=Name, type=BYTE_ARRAY, convertedtype=UTF8, bloomfilter=true, bloomfiltersize=4096"`
	Age      int32   `parquet:"name=Age, type=INT32"`
	Score    float64 `parquet:"name=Score, type=DOUBLE, bloomfilter=true"`
	Category string  `parquet:"name=Category, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func main() {
	fw, err := os.Create("bloom-filter.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[BloomFilterData](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}
	for i := range 10 {
		value := BloomFilterData{
			ID:       int64(i),
			Name:     fmt.Sprintf("name-%d", i),
			Age:      int32(20 + i),
			Score:    float64(i) * 1.5,
			Category: fmt.Sprintf("cat-%d", i%3),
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
