package main

import (
	"context"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// One ZSTD page of repeated PLAIN values decompresses past the reader's
// 256 MB default while the file itself stays tiny.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
}

func main() {
	path := "large-decompressed-page.parquet"

	fw, err := os.Create(path)
	if err != nil {
		log.Fatalf("Can't create file: %v", err)
	}

	pw, err := parquet.NewWriter[Record](context.Background(), fw,
		parquet.WithNP(1),
		parquet.WithCompressionCodec(format.CompressionCodec_ZSTD),
		parquet.WithRowGroupSize(512*1024*1024),
		parquet.WithPageSize(512*1024*1024),
	)
	if err != nil {
		log.Fatalf("Can't create writer: %v", err)
	}

	// 3.5M values of 79 bytes plus a 4-byte length each come to about 290 MB.
	const numRecords = 3_500_000
	value := "this value repeats in every row so the page compresses to almost nothing at all"
	for range numRecords {
		if err = pw.Write(context.Background(), Record{Value: value}); err != nil {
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
