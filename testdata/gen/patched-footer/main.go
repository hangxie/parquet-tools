package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"reflect"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// These fixtures mimic files from other writers that parquet-go itself refuses
// to produce, so a valid file is written first and its footer patched after.

type Shoe struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

var shoes = []any{
	Shoe{"nike", "air_griffey"},
	Shoe{"fila", "grant_hill_2"},
	Shoe{"steph_curry", "curry7"},
}

// LegacyTimes holds times as writers before the logical type annotated them, by converted type alone.
type LegacyTimes struct {
	TimestampMillis int64 `parquet:"name=timestamp_millis, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
	TimestampMicros int64 `parquet:"name=timestamp_micros, type=INT64, convertedtype=TIMESTAMP_MICROS"`
	TimeMillis      int32 `parquet:"name=time_millis, type=INT32, convertedtype=TIME_MILLIS"`
	TimeMicros      int64 `parquet:"name=time_micros, type=INT64, convertedtype=TIME_MICROS"`
}

var legacyTimes = []any{
	// 2024-01-15T10:30:00.123456Z and 10:30:00.123456
	LegacyTimes{1705314600123, 1705314600123456, 37800123, 37800123456},
	// 1969-12-31T23:59:59.999999Z and 23:59:59.999999
	LegacyTimes{-1, -1, 86399999, 86399999999},
}

// Mismatched holds columns to annotate with types their physical type cannot store.
type Mismatched struct {
	UUID     []byte `parquet:"name=uuid, type=FIXED_LEN_BYTE_ARRAY, length=8"`
	Float16  []byte `parquet:"name=float16, type=FIXED_LEN_BYTE_ARRAY, length=8"`
	Interval []byte `parquet:"name=interval, type=FIXED_LEN_BYTE_ARRAY, length=8"`
	Geometry []byte `parquet:"name=geometry, type=FIXED_LEN_BYTE_ARRAY, length=8"`
	BSON     int32  `parquet:"name=bson, type=INT32"`
}

var mismatched = []any{
	Mismatched{[]byte("uuid---1"), []byte("float--1"), []byte("interva1"), []byte("geometr1"), 1},
	Mismatched{[]byte("uuid---2"), []byte("float--2"), []byte("interva2"), []byte("geometr2"), 2},
}

// Student holds the rows of parquet-go's example/csv_write.
type Student struct {
	Name   string  `parquet:"name=Name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
	Age    int32   `parquet:"name=Age, type=INT32"`
	Id     int64   `parquet:"name=Id, type=INT64"`
	Weight float32 `parquet:"name=Weight, type=FLOAT"`
	Sex    bool    `parquet:"name=Sex, type=BOOLEAN"`
}

func students() []any {
	var rows []any
	for i := range 10 {
		row := Student{Name: "Student Name", Age: int32(20 + i%5), Id: int64(i), Weight: 50 + float32(i)*0.1, Sex: i%2 == 0}
		named := row
		named.Name = fmt.Sprintf("Student Name_%d", i)
		rows = append(rows, named, row)
	}
	return rows
}

func main() {
	// Lengths past the end of the file once made readers allocate them before reading.
	const pastEOF = 1 << 30
	fixtures := []struct {
		name           string
		magic          string
		rows           []any // shoes when nil
		rowGroupPerRow bool
		footerLen      uint32 // stored in place of the real footer length when set
		patch          func(*format.FileMetaData)
	}{
		{name: "bad-footer-magic.parquet", magic: "XXXX", patch: func(*format.FileMetaData) {}},
		{name: "negative-num-rows.parquet", magic: "PAR1", patch: func(md *format.FileMetaData) { md.NumRows = -1 }},
		{name: "repeated-root.parquet", magic: "PAR1", patch: func(md *format.FileMetaData) {
			md.Schema[0].RepetitionType = new(format.FieldRepetitionType_REPEATED)
		}},
		// A small copy of one fault in parquet-testing's ARROW-GH-41317.parquet, whose second row group
		// stores timestampWus_no_tz for timestamp_us_no_tz; mislabeled-page-type.parquet copies the other.
		// Readers match the first row group by path when they open the file, so the bad path must be in
		// a later one. Source and issue:
		// https://github.com/apache/parquet-testing/blob/89ec47ee5fae5a8d865ca3321b4f9a3b209a53c2/bad_data/ARROW-GH-41317.parquet
		// https://github.com/apache/arrow/issues/41317
		{name: "corrupt-column-path.parquet", magic: "PAR1", rowGroupPerRow: true, patch: func(md *format.FileMetaData) {
			md.RowGroups[1].Columns[1].MetaData.PathInSchema = []string{"shoeWname"}
		}},
		// Readers that match chunks by stored path read each column's data for the other.
		{name: "swapped-column-paths.parquet", magic: "PAR1", rowGroupPerRow: true, patch: func(md *format.FileMetaData) {
			a, b := md.RowGroups[1].Columns[0].MetaData, md.RowGroups[1].Columns[1].MetaData
			a.PathInSchema, b.PathInSchema = b.PathInSchema, a.PathInSchema
		}},
		// Sibling names that differ only in case, as case-sensitive writers such as Spark allow.
		{name: "case-colliding-columns.parquet", magic: "PAR1", patch: func(md *format.FileMetaData) {
			md.Schema[2].Name = "Shoe_brand"
			for _, rg := range md.RowGroups {
				rg.Columns[1].MetaData.PathInSchema = []string{"Shoe_brand"}
			}
		}},
		// The legacy converted types stand for UTC-adjusted values, so dropping the logical type keeps their meaning.
		{name: "legacy-time-types.parquet", magic: "PAR1", rows: legacyTimes, patch: func(md *format.FileMetaData) {
			for _, se := range md.Schema {
				se.LogicalType = nil
			}
		}},
		// The spec has readers ignore an annotation on a physical type it does not belong to:
		// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#unsupported-logical-types
		{name: "mismatched-annotations.parquet", magic: "PAR1", rows: mismatched, patch: func(md *format.FileMetaData) {
			md.Schema[1].LogicalType = &format.LogicalType{UUID: format.NewUUIDType()}
			md.Schema[2].LogicalType = &format.LogicalType{FLOAT16: format.NewFloat16Type()}
			md.Schema[3].ConvertedType = new(format.ConvertedType_INTERVAL)
			md.Schema[4].LogicalType = &format.LogicalType{GEOMETRY: format.NewGeometryType()}
			md.Schema[5].ConvertedType = new(format.ConvertedType_BSON)
		}},
		// Column statistics are optional; Name keeps its own so the file has chunks with and without.
		{name: "nil-statistics.parquet", magic: "PAR1", rows: students(), patch: func(md *format.FileMetaData) {
			for _, column := range md.RowGroups[0].Columns[1:] {
				column.MetaData.Statistics = nil
			}
		}},
		{name: "footer-length-past-eof.parquet", magic: "PAR1", footerLen: pastEOF, patch: func(*format.FileMetaData) {}},
		{name: "page-index-past-eof.parquet", magic: "PAR1", patch: func(md *format.FileMetaData) {
			column := md.RowGroups[0].Columns[0]
			column.ColumnIndexLength = new(int32(pastEOF))
			column.OffsetIndexLength = new(int32(pastEOF))
		}},
	}

	for _, f := range fixtures {
		if f.rows == nil {
			f.rows = shoes
		}
		if err := writeBase(f.name, f.rows, f.rowGroupPerRow); err != nil {
			log.Fatalln("write error:", err)
		}
		if err := patchFooter(f.name, f.magic, f.footerLen, f.patch); err != nil {
			log.Fatalln("patch error:", err)
		}
		fmt.Println("Generated", f.name)
	}
}

func writeBase(path string, rows []any, rowGroupPerRow bool) error {
	fw, err := os.Create(path)
	if err != nil {
		return err
	}
	pw, err := parquet.NewWriter[any](
		context.Background(),
		fw,
		parquet.WithSchema(reflect.New(reflect.TypeOf(rows[0])).Interface()),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
		// Page inspection must still return the first row when the index is corrupt.
		parquet.WithPageSize(1),
	)
	if err != nil {
		_ = fw.Close()
		return err
	}
	for _, row := range rows {
		if err := pw.Write(context.Background(), row); err != nil {
			return err
		}
		if rowGroupPerRow {
			if err := pw.Flush(context.Background()); err != nil {
				return err
			}
		}
	}
	if err := pw.CloseContext(context.Background()); err != nil {
		return err
	}
	return fw.Close()
}

// patchFooter rewrites the Thrift footer through patch and ends the file with magic.
func patchFooter(path, magic string, storedLen uint32, patch func(*format.FileMetaData)) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if len(data) < 8 || string(data[len(data)-4:]) != "PAR1" {
		return fmt.Errorf("not a valid parquet file")
	}

	footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	footerStart := len(data) - 8 - footerLen

	footer := format.NewFileMetaData()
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
