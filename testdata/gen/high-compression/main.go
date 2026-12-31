package main

import (
	"context"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// Record uses PLAIN encoding (no dictionary) with a single repeated string value
// to achieve extreme compression ratios.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
}

func main() {
	path := "high-compression.parquet"

	fw, err := os.Create(path)
	if err != nil {
		log.Fatalf("Can't create file: %v", err)
	}

	pw, err := parquet.NewWriter[Record](context.Background(), fw,
		parquet.WithNP(1),
		parquet.WithCompressionCodec(format.CompressionCodec_ZSTD),
		parquet.WithRowGroupSize(512*1024*1024), // 512MB row groups
		parquet.WithPageSize(512*1024*1024),     // 512MB pages to maximize compression ratio
	)
	if err != nil {
		log.Fatalf("Can't create writer: %v", err)
	}

	// Write 2M identical records — compresses extremely well with PLAIN encoding
	const numRecords = 2_000_000
	repeatedValue := "this is a repeated value that appears in every single row of the parquet file"
	for range numRecords {
		if err = pw.Write(context.Background(), Record{Value: repeatedValue}); err != nil {
			log.Fatalf("Write error: %v", err)
		}
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		log.Fatalf("close parquet writer: %v", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
