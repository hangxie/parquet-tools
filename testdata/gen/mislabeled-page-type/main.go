package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// A small copy of one fault in parquet-testing's ARROW-GH-41317.parquet: the only data page of a
// column is typed INDEX_PAGE, so readers skip it and find no data. corrupt-column-path.parquet,
// from patched-footer, copies the file's other fault. Source and issue:
// https://github.com/apache/parquet-testing/blob/89ec47ee5fae5a8d865ca3321b4f9a3b209a53c2/bad_data/ARROW-GH-41317.parquet
// https://github.com/apache/arrow/issues/41317

type Shoe struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

const path = "mislabeled-page-type.parquet"

func main() {
	if err := write(); err != nil {
		fmt.Fprintln(os.Stderr, "write error:", err)
		os.Exit(1)
	}
	if err := mislabelPage(); err != nil {
		fmt.Fprintln(os.Stderr, "patch error:", err)
		os.Exit(1)
	}
	fmt.Println("Generated", path)
}

func write() error {
	fw, err := os.Create(path)
	if err != nil {
		return err
	}
	pw, err := parquet.NewWriter[Shoe](context.Background(), fw,
		parquet.WithNP(1),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		_ = fw.Close()
		return err
	}
	for _, shoe := range []Shoe{{"nike", "air_griffey"}, {"fila", "grant_hill_2"}, {"steph_curry", "curry7"}} {
		if err := pw.Write(context.Background(), shoe); err != nil {
			return err
		}
	}
	if err := pw.CloseContext(context.Background()); err != nil {
		return err
	}
	return fw.Close()
}

// mislabelPage retypes the data page of the second column; the new type keeps the header's length, so no offset moves.
func mislabelPage() error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footer := format.NewFileMetaData()
	footerBuf := thrift.NewTMemoryBufferLen(footerLen)
	if _, err := footerBuf.Write(data[len(data)-8-footerLen : len(data)-8]); err != nil {
		return err
	}
	if err := footer.Read(context.Background(), thrift.NewTCompactProtocolConf(footerBuf, &thrift.TConfiguration{})); err != nil {
		return err
	}
	column := footer.RowGroups[0].Columns[1].MetaData
	if column.DictionaryPageOffset != nil {
		return fmt.Errorf("want the data page first in the column chunk")
	}
	offset := int(column.DataPageOffset)

	headerBuf := thrift.NewTMemoryBufferLen(len(data) - offset)
	if _, err := headerBuf.Write(data[offset:]); err != nil {
		return err
	}
	remaining := headerBuf.Len()
	header := format.NewPageHeader()
	if err := header.Read(context.Background(), thrift.NewTCompactProtocolConf(headerBuf, &thrift.TConfiguration{})); err != nil {
		return err
	}
	headerLen := remaining - headerBuf.Len()
	if header.Type != format.PageType_DATA_PAGE || int64(headerLen)+int64(header.CompressedPageSize) != column.TotalCompressedSize {
		return fmt.Errorf("want one data page in the column chunk")
	}

	header.Type = format.PageType_INDEX_PAGE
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
