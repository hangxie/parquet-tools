package main

import (
	"context"
	"log"
	"os"
	"strings"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// 3,000 values in one page as runs of 700 identical 1,000-byte values, so runs of
// shared values cross the reader's 1,024-value batches.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=DELTA_BYTE_ARRAY, omitstats=true"`
}

func main() {
	path := "delta-byte-array-runs.parquet"

	fw, err := os.Create(path)
	if err != nil {
		log.Fatalf("Can't create file: %v", err)
	}

	pw, err := parquet.NewWriter[Record](context.Background(), fw,
		parquet.WithNP(1),
		parquet.WithDataPageVersion(2),
		parquet.WithCompressionCodec(format.CompressionCodec_ZSTD),
		parquet.WithPageSize(64*1024*1024),
	)
	if err != nil {
		log.Fatalf("Can't create writer: %v", err)
	}

	for i := range 3000 {
		value := strings.Repeat(string(rune('a'+i/700)), 1000)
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
