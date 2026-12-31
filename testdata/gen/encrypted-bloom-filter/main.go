package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// A plaintext footer names every bloom filter without a key, while sizing one reads
// the filter header from an encrypted chunk. Metadata-only commands must still work.
// Filtered columns cover all three ways a chunk can be keyed: a column key, the
// footer key, and no encryption at all.
type EncryptedBloomFilterData struct {
	ID     int64   `parquet:"name=ID, type=INT64, bloomfilter=true"`
	Name   string  `parquet:"name=Name, type=BYTE_ARRAY, convertedtype=UTF8, bloomfilter=true, bloomfiltersize=4096"`
	Age    int32   `parquet:"name=Age, type=INT32"`
	Footer float64 `parquet:"name=Footer, type=DOUBLE, bloomfilter=true, bloomfiltersize=2048"`
}

// Same keys the golden script passes as ENC_FOOTER_KEY and ENC_DOUBLE_KEY.
var (
	footerKey = []byte("0123456789012345")
	columnKey = []byte("1234567890123450")
)

func main() {
	fw, err := os.Create("encrypted-bloom-filter.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[EncryptedBloomFilterData](context.Background(), fw,
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
		parquet.WithFooterKey(footerKey),
		parquet.WithPlaintextFooter(true),
		// Name stays plaintext, so its filter is sizable with no key at all.
		parquet.WithColumnEncrypted(parquet.ColumnPath{"ID"}, parquet.ColumnKey(columnKey)),
		// Keyed by the footer rather than by itself, the other way a chunk can be
		// unreadable without turning that into a failed command.
		parquet.WithColumnEncrypted(parquet.ColumnPath{"Footer"}, parquet.ColumnFooterKey()),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}
	for i := range 10 {
		value := EncryptedBloomFilterData{
			ID:     int64(i),
			Name:   fmt.Sprintf("name-%d", i),
			Age:    int32(20 + i),
			Footer: float64(i) * 1.5,
		}
		if err = pw.Write(context.Background(), value); err != nil {
			log.Fatalln("Write error", err)
		}
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		log.Fatalln("close parquet writer", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
