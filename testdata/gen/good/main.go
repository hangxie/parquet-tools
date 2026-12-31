package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type Shoe struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

var shoes = []Shoe{
	{"nike", "air_griffey"},
	{"fila", "grant_hill_2"},
	{"steph_curry", "curry7"},
}

func writeFile(filename string, codec format.CompressionCodec) error {
	fw, err := os.Create(filename)
	if err != nil {
		return fmt.Errorf("can't create local file %s: %w", filename, err)
	}

	pw, err := parquet.NewWriter[Shoe](
		context.Background(),
		fw,
		// The inspect fixtures exercise a separate data page for each shoe.
		parquet.WithPageSize(1),
		parquet.WithCompressionCodec(codec),
	)
	if err != nil {
		_ = fw.Close()
		return fmt.Errorf("can't create parquet writer for %s: %w", filename, err)
	}

	for _, s := range shoes {
		if err = pw.Write(context.Background(), s); err != nil {
			return fmt.Errorf("write error for %s: %w", filename, err)
		}
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		return fmt.Errorf("close parquet writer for %s: %w", filename, err)
	}
	if err = fw.Close(); err != nil {
		return fmt.Errorf("close error for %s: %w", filename, err)
	}
	return nil
}

func main() {
	files := []struct {
		name  string
		codec format.CompressionCodec
	}{
		{"good.parquet", format.CompressionCodec_GZIP},
		{"good-snappy.parquet", format.CompressionCodec_SNAPPY},
	}

	for _, f := range files {
		if err := writeFile(f.name, f.codec); err != nil {
			log.Fatalln(err)
		}
	}
}
