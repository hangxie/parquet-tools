package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strings"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

// One ZSTD page decompresses to 64 MiB while its header declares 2 MiB. The
// declared size keeps the header's varint width, so no offset in the file moves.
type Record struct {
	Value string `parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
}

const (
	path         = "understated-page-size.parquet"
	numRecords   = 64 * 1024
	declaredSize = 2 << 20
)

func main() {
	if err := write(); err != nil {
		fmt.Fprintln(os.Stderr, "write error:", err)
		os.Exit(1)
	}
	if err := understatePageSize(); err != nil {
		fmt.Fprintln(os.Stderr, "patch error:", err)
		os.Exit(1)
	}
	fmt.Println("Generated", path)
}

func write() error {
	fw, err := local.NewLocalFileWriter(path)
	if err != nil {
		return err
	}
	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, new(Record),
		writer.WithNP(1),
		writer.WithCompressionCodec(parquet.CompressionCodec_ZSTD),
		writer.WithRowGroupSize(512<<20),
		writer.WithPageSize(512<<20),
	)
	if err != nil {
		_ = fw.Close()
		return err
	}
	// Each value takes 1 KiB with its 4-byte length prefix.
	value := strings.Repeat("x", 1020)
	for range numRecords {
		if err := pw.WriteWithContext(context.Background(), Record{Value: value}); err != nil {
			return err
		}
	}
	if err := pw.WriteStopWithContext(context.Background()); err != nil {
		return err
	}
	return fw.Close()
}

func understatePageSize() error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footer := parquet.NewFileMetaData()
	footerBuf := thrift.NewTMemoryBufferLen(footerLen)
	if _, err := footerBuf.Write(data[len(data)-8-footerLen : len(data)-8]); err != nil {
		return err
	}
	if err := footer.Read(context.Background(), thrift.NewTCompactProtocolConf(footerBuf, &thrift.TConfiguration{})); err != nil {
		return err
	}
	if len(footer.RowGroups) != 1 || len(footer.RowGroups[0].Columns) != 1 {
		return fmt.Errorf("want one row group with one column")
	}
	offset := int(footer.RowGroups[0].Columns[0].MetaData.DataPageOffset)

	headerBuf := thrift.NewTMemoryBufferLen(len(data) - offset)
	if _, err := headerBuf.Write(data[offset:]); err != nil {
		return err
	}
	remaining := headerBuf.Len()
	header := parquet.NewPageHeader()
	if err := header.Read(context.Background(), thrift.NewTCompactProtocolConf(headerBuf, &thrift.TConfiguration{})); err != nil {
		return err
	}
	headerLen := remaining - headerBuf.Len()
	if header.UncompressedPageSize < numRecords*1024 {
		return fmt.Errorf("page holds %d bytes, want all %d rows in one page", header.UncompressedPageSize, numRecords)
	}

	header.UncompressedPageSize = declaredSize
	out := thrift.NewTMemoryBuffer()
	if err := header.Write(context.Background(), thrift.NewTCompactProtocolConf(out, &thrift.TConfiguration{})); err != nil {
		return err
	}
	if out.Len() != headerLen {
		return fmt.Errorf("page header length changed from %d to %d", headerLen, out.Len())
	}
	var result bytes.Buffer
	result.Write(data[:offset])
	result.Write(out.Bytes())
	result.Write(data[offset+headerLen:])
	return os.WriteFile(path, result.Bytes(), 0o644)
}
