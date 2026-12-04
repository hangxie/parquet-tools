package main

import (
	"context"
	"log"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

type Shoe struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
}

func main() {
	fw, err := local.NewLocalFileWriter("dict-page.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Shoe),
		writer.WithNP(4),
		writer.WithCompressionCodec(parquet.CompressionCodec_GZIP),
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
		if err = pw.WriteWithContext(context.Background(), shoe); err != nil {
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
