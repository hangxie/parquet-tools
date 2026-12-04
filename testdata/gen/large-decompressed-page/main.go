package main

import (
	"context"
	"log"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

// One ZSTD page of repeated PLAIN values decompresses past the reader's
// 256 MB default while the file itself stays tiny.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
}

func main() {
	path := "large-decompressed-page.parquet"

	fw, err := local.NewLocalFileWriter(path)
	if err != nil {
		log.Fatalf("Can't create file: %v", err)
	}

	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Record),
		writer.WithNP(1),
		writer.WithCompressionCodec(parquet.CompressionCodec_ZSTD),
		writer.WithRowGroupSize(512*1024*1024),
		writer.WithPageSize(512*1024*1024),
	)
	if err != nil {
		log.Fatalf("Can't create writer: %v", err)
	}

	// 3.5M values of 79 bytes plus a 4-byte length each come to about 290 MB.
	const numRecords = 3_500_000
	value := "this value repeats in every row so the page compresses to almost nothing at all"
	for range numRecords {
		if err = pw.WriteWithContext(context.Background(), Record{Value: value}); err != nil {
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
