package main

import (
	"context"
	"log"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

// Record uses PLAIN encoding (no dictionary) with a single repeated string value
// to achieve extreme compression ratios.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
}

func main() {
	path := "high-compression.parquet"

	fw, err := local.NewLocalFileWriter(path)
	if err != nil {
		log.Fatalf("Can't create file: %v", err)
	}

	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Record),
		writer.WithNP(1),
		writer.WithCompressionCodec(parquet.CompressionCodec_ZSTD),
		writer.WithRowGroupSize(512*1024*1024), // 512MB row groups
		writer.WithPageSize(512*1024*1024),     // 512MB pages to maximize compression ratio
	)
	if err != nil {
		log.Fatalf("Can't create writer: %v", err)
	}

	// Write 2M identical records — compresses extremely well with PLAIN encoding
	const numRecords = 2_000_000
	repeatedValue := "this is a repeated value that appears in every single row of the parquet file"
	for range numRecords {
		if err = pw.WriteWithContext(context.Background(), Record{Value: repeatedValue}); err != nil {
			log.Fatalf("Write error: %v", err)
		}
	}
	if err = pw.WriteStopWithContext(context.Background()); err != nil {
		log.Fatalf("WriteStop error: %v", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
