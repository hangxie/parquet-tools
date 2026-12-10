package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"os"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
)

// These fixtures mimic files from other writers that parquet-go itself refuses
// to produce, so a valid file is written first and its footer patched after.

type Shoe struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

var shoes = []Shoe{
	{"nike", "air_griffey"},
	{"fila", "grant_hill_2"},
	{"steph_curry", "curry7"},
}

func main() {
	// Lengths past the end of the file once made readers allocate them before reading.
	const pastEOF = 1 << 30
	fixtures := []struct {
		name           string
		magic          string
		rowGroupPerRow bool
		footerLen      uint32 // stored in place of the real footer length when set
		patch          func(*parquet.FileMetaData)
	}{
		{name: "bad-footer-magic.parquet", magic: "XXXX", patch: func(*parquet.FileMetaData) {}},
		{name: "negative-num-rows.parquet", magic: "PAR1", patch: func(md *parquet.FileMetaData) { md.NumRows = -1 }},
		{name: "repeated-root.parquet", magic: "PAR1", patch: func(md *parquet.FileMetaData) {
			md.Schema[0].RepetitionType = new(parquet.FieldRepetitionType_REPEATED)
		}},
		// Mimics testdata/ARROW-GH-41317.parquet, whose second row group stores timestampWus_no_tz
		// for timestamp_us_no_tz. Readers match the first row group by path when they open the
		// file, so the bad path must be in a later one. Source and issue:
		// https://github.com/apache/parquet-testing/blob/89ec47ee5fae5a8d865ca3321b4f9a3b209a53c2/bad_data/ARROW-GH-41317.parquet
		// https://github.com/apache/arrow/issues/41317
		{name: "corrupt-column-path.parquet", magic: "PAR1", rowGroupPerRow: true, patch: func(md *parquet.FileMetaData) {
			md.RowGroups[1].Columns[1].MetaData.PathInSchema = []string{"shoeWname"}
		}},
		// Readers that match chunks by stored path read each column's data for the other.
		{name: "swapped-column-paths.parquet", magic: "PAR1", rowGroupPerRow: true, patch: func(md *parquet.FileMetaData) {
			a, b := md.RowGroups[1].Columns[0].MetaData, md.RowGroups[1].Columns[1].MetaData
			a.PathInSchema, b.PathInSchema = b.PathInSchema, a.PathInSchema
		}},
		// Sibling names that differ only in case, as case-sensitive writers such as Spark allow.
		{name: "case-colliding-columns.parquet", magic: "PAR1", patch: func(md *parquet.FileMetaData) {
			md.Schema[2].Name = "Shoe_brand"
			for _, rg := range md.RowGroups {
				rg.Columns[1].MetaData.PathInSchema = []string{"Shoe_brand"}
			}
		}},
		{name: "footer-length-past-eof.parquet", magic: "PAR1", footerLen: pastEOF, patch: func(*parquet.FileMetaData) {}},
		{name: "page-index-past-eof.parquet", magic: "PAR1", patch: func(md *parquet.FileMetaData) {
			column := md.RowGroups[0].Columns[0]
			column.ColumnIndexLength = new(int32(pastEOF))
			column.OffsetIndexLength = new(int32(pastEOF))
		}},
	}

	for _, f := range fixtures {
		if err := writeBase(f.name, f.rowGroupPerRow); err != nil {
			log.Fatalln("write error:", err)
		}
		if err := patchFooter(f.name, f.magic, f.footerLen, f.patch); err != nil {
			log.Fatalln("patch error:", err)
		}
		fmt.Println("Generated", f.name)
	}
}

func writeBase(path string, rowGroupPerRow bool) error {
	fw, err := local.NewLocalFileWriter(path)
	if err != nil {
		return err
	}
	pw, err := writer.NewParquetWriterWithContext(
		context.Background(),
		fw, new(Shoe),
		writer.WithCompressionCodec(parquet.CompressionCodec_SNAPPY),
	)
	if err != nil {
		_ = fw.Close()
		return err
	}
	for _, s := range shoes {
		if err := pw.WriteWithContext(context.Background(), s); err != nil {
			return err
		}
		if rowGroupPerRow {
			if err := pw.FlushWithContext(context.Background(), true); err != nil {
				return err
			}
		}
	}
	if err := pw.WriteStopWithContext(context.Background()); err != nil {
		return err
	}
	return fw.Close()
}

// patchFooter rewrites the Thrift footer through patch and ends the file with magic.
func patchFooter(path, magic string, storedLen uint32, patch func(*parquet.FileMetaData)) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if len(data) < 8 || string(data[len(data)-4:]) != "PAR1" {
		return fmt.Errorf("not a valid parquet file")
	}

	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerStart := len(data) - 8 - footerLen

	footer := parquet.NewFileMetaData()
	buf := thrift.NewTMemoryBufferLen(footerLen)
	if _, err := buf.Write(data[footerStart : footerStart+footerLen]); err != nil {
		return err
	}
	if err := footer.Read(context.Background(), thrift.NewTCompactProtocolConf(buf, &thrift.TConfiguration{})); err != nil {
		return err
	}

	patch(footer)

	out := thrift.NewTMemoryBuffer()
	if err := footer.Write(context.Background(), thrift.NewTCompactProtocolConf(out, &thrift.TConfiguration{})); err != nil {
		return err
	}

	if storedLen == 0 {
		storedLen = uint32(out.Len())
	}
	var result bytes.Buffer
	result.Write(data[:footerStart])
	result.Write(out.Bytes())
	result.Write(binary.LittleEndian.AppendUint32(nil, storedLen))
	result.WriteString(magic)
	return os.WriteFile(path, result.Bytes(), 0o644)
}
