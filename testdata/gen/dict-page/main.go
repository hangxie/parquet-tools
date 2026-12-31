package main

import (
	"context"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type Shoe struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

func main() {
	fw, err := os.Create("dict-page.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[Shoe](context.Background(), fw,
		parquet.WithPageSize(10),
		parquet.WithCompressionCodec(format.CompressionCodec_GZIP),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	// Create records with repeating brand values to benefit from dictionary encoding
	brands := []string{"nike", "adidas", "reebok"}
	shoes := []string{"air_jordan", "ultra_boost", "classic_leather", "suede_classic", "990v5"}
	for i, shoe := range shoes {
		shoe := Shoe{
			ShoeBrand: brands[i%len(brands)],
			ShoeName:  shoe,
		}
		if err = pw.Write(context.Background(), shoe); err != nil {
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
