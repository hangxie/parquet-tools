package main

import (
	"context"
	"log"
	"os"
	"strings"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// Every value extends the previous one by 512 bytes, so DELTA_BYTE_ARRAY stores
// only the suffix and one small page decodes to over 256 MB of distinct values.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=DELTA_BYTE_ARRAY, omitstats=true"`
}

func main() {
	path := "delta-byte-array-bomb.parquet"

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

	for i := range 1024 {
		if err = pw.Write(context.Background(), Record{Value: strings.Repeat("x", (i+1)*512)}); err != nil {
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
