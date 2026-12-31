package main

import (
	"context"
	"log"
	"os"
	"strings"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// Every value repeats the previous one in full, so DELTA_BYTE_ARRAY stores it as
// a prefix length alone; the reader shares one copy, so 300 MB of values fit the batch budget.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=DELTA_BYTE_ARRAY, omitstats=true"`
}

func main() {
	path := "delta-byte-array-repeat.parquet"

	fw, err := os.Create(path)
	if err != nil {
		log.Fatalf("Can't create file: %v", err)
	}

	pw, err := parquet.NewWriter[Record](context.Background(), fw,
		parquet.WithNP(1),
		parquet.WithDataPageVersion(2),
		parquet.WithCompressionCodec(format.CompressionCodec_ZSTD),
		parquet.WithPageSize(512*1024*1024),
	)
	if err != nil {
		log.Fatalf("Can't create writer: %v", err)
	}

	value := strings.Repeat("x", 300*1024)
	for range 1024 {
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
