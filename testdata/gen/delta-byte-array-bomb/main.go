package main

import (
	"context"
	"log"
	"strings"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

// Every value extends the previous one by 512 bytes, so DELTA_BYTE_ARRAY stores
// only the suffix and one small page decodes to over 256 MB of distinct values.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=DELTA_BYTE_ARRAY, omitstats=true"`
}

func main() {
	path := "delta-byte-array-bomb.parquet"

	fw, err := local.NewLocalFileWriter(path)
	if err != nil {
		log.Fatalf("Can't create file: %v", err)
	}

	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Record),
		writer.WithNP(1),
		writer.WithDataPageVersion(2),
		writer.WithCompressionCodec(parquet.CompressionCodec_ZSTD),
		writer.WithPageSize(512*1024*1024),
	)
	if err != nil {
		log.Fatalf("Can't create writer: %v", err)
	}

	for i := range 1024 {
		if err = pw.WriteWithContext(context.Background(), Record{Value: strings.Repeat("x", (i+1)*512)}); err != nil {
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
