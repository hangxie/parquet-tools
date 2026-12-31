package cat

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/parquet-tools/parquet-go"
	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	pio "github.com/hangxie/parquet-tools/io"
	pschema "github.com/hangxie/parquet-tools/schema"
)

func writeTruncatedColumnChunk(t *testing.T) string {
	t.Helper()

	const sourcePath = "../../testdata/good.parquet"
	data, err := os.ReadFile(sourcePath)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(data), 8)

	fileReader, err := pio.NewParquetFileReader(context.Background(), sourcePath, pio.ReadOption{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fileReader.PFile.Close()) })

	// The chunk's bytes end after its one three-row page, but its metadata declares two more values.
	column := fileReader.Footer.RowGroups[0].Columns[0]
	column.MetaData.NumValues += 2

	fileReader.Footer.NumRows += 2
	rowGroup := fileReader.Footer.RowGroups[0]
	rowGroup.NumRows += 2

	serializer := thrift.NewTSerializer()
	serializer.Protocol = thrift.NewTCompactProtocolFactoryConf(
		&thrift.TConfiguration{},
	).GetProtocol(serializer.Transport)
	footer, err := serializer.Write(context.Background(), fileReader.Footer)
	require.NoError(t, err)

	oldFooterSize := int(binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4]))
	bodyEnd := len(data) - oldFooterSize - 8
	require.GreaterOrEqual(t, bodyEnd, 4)

	truncated := append([]byte(nil), data[:bodyEnd]...)
	truncated = append(truncated, footer...)
	truncated = binary.LittleEndian.AppendUint32(truncated, uint32(len(footer)))
	truncated = append(truncated, data[len(data)-4:]...)

	path := filepath.Join(t.TempDir(), "truncated-column-chunk.parquet")
	require.NoError(t, os.WriteFile(path, truncated, 0o600))
	return path
}

var (
	encFooterKey = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
	encDoubleKey = "MTIzNDU2Nzg5MDEyMzQ1MA=="
	encFloatKey  = "MTIzNDU2Nzg5MDEyMzQ1MQ=="
	encAADPrefix = new("dGVzdGVy")
	encWrongKey  = "d3Jvbmd3cm9uZ3dyb25nMQ=="
)

func TestCmd(t *testing.T) {
	rOpt := pio.ReadOption{}
	testCases := map[string]struct {
		cmd    Cmd
		golden string
		errMsg string
	}{
		// error cases
		"non-existent-file": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "file/does/not/exist"},
			errMsg: "no such file or directory",
		},
		// From https://github.com/apache/parquet-testing/blob/8eb0213c491752c9bbb1b884fcbb21deb548e464/bad_data/PARQUET-1481.parquet
		"parquet-1481": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "../../testdata/PARQUET-1481.parquet"},
			errMsg: "unknown physical type",
		},
		"bad-footer-magic": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "../../testdata/bad-footer-magic.parquet"},
			errMsg: `invalid footer magic "XXXX"`,
		},
		"negative-num-rows": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "../../testdata/negative-num-rows.parquet"},
			errMsg: "file num_rows -1 is negative",
		},
		// From https://github.com/apache/parquet-testing/blob/cb7a9674142c137367bf75a01b79c6e214a73199/bad_data/ARROW-RS-GH-6229-LEVELS.parquet
		"arrow-rs-gh-6229": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "../../testdata/ARROW-RS-GH-6229-LEVELS.parquet"},
			errMsg: "data page value count 21 exceeds column chunk total 1",
		},
		"delta-byte-array-bomb": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "../../testdata/delta-byte-array-bomb.parquet"},
			errMsg: "exceeds remaining batch budget",
		},
		"max-decoded-batch-bytes-lowered": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecodedBatchBytes: 1 << 20}, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "../../testdata/delta-byte-array-bomb.parquet"},
			errMsg: "under the 1048576-byte limit",
		},
		// The largest page in good.parquet is 41 bytes stored and 16 decompressed.
		"max-page-size-below-largest-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: 40}, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: false, URI: "../../testdata/good.parquet"},
			errMsg: "exceeds limit 40",
		},
		"max-decompressed-size-below-largest-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 15}, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: false, URI: "../../testdata/good.parquet"},
			errMsg: "exceeds maximum allowed size 15",
		},
		"large-decompressed-page-default": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "../../testdata/large-decompressed-page.parquet"},
			errMsg: "exceeds maximum allowed size 268435456",
		},
		"max-page-size-invalid": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: -2}, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "../../testdata/good.parquet"},
			errMsg: "invalid --max-page-size -2",
		},
		"invalid-read-page-size": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 0, SampleRatio: 0.5, Format: "json", NoHeader: false, URI: "does/not/matter", Concurrent: true},
			errMsg: "invalid read page size",
		},
		"invalid-skip-size": {
			cmd:    Cmd{ReadOption: rOpt, Skip: -10, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "json", NoHeader: false, URI: "does/not/matter"},
			errMsg: "invalid skip -10",
		},
		"sampling-too-high": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 10, Limit: 10, ReadPageSize: 10, SampleRatio: 2.0, Format: "json", NoHeader: false, URI: "does/not/matter", Concurrent: true},
			errMsg: "invalid sampling",
		},
		"sampling-too-low": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 10, Limit: 10, ReadPageSize: 10, SampleRatio: -0.5, Format: "json", NoHeader: false, URI: "does/not/matter"},
			errMsg: "invalid sampling",
		},
		"invalid-format": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 10, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "foobar", NoHeader: false, URI: "does/not/matter"},
			errMsg: "unknown format: [foobar]",
		},
		"fail-on-int96": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 10, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "json", NoHeader: true, URI: "../../testdata/all-types.parquet", FailOnInt96: true},
			errMsg: "type INT96 which is not supported",
		},
		"nested-schema-csv": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 10, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "csv", NoHeader: true, URI: "../../testdata/all-types.parquet"},
			errMsg: "field [Variant] is not scalar type",
		},
		"nested-schema-tsv": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 10, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "tsv", NoHeader: true, URI: "../../testdata/all-types.parquet"},
			errMsg: "field [Variant] is not scalar type",
		},
		"geospatial-csv": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 10, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "csv", NoHeader: true, URI: "../../testdata/geospatial.parquet"},
			errMsg: "field [Geometry] is not scalar type",
		},
		"geospatial-tsv": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 10, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "tsv", NoHeader: true, URI: "../../testdata/geospatial.parquet"},
			errMsg: "field [Geometry] is not scalar type",
		},
		// From https://github.com/apache/parquet-testing/blob/89ec47ee5fae5a8d865ca3321b4f9a3b209a53c2/bad_data/ARROW-GH-41321.parquet
		"arrow-gh-41321": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "../../testdata/ARROW-GH-41321.parquet"},
			errMsg: "failed to cat",
		},
		"concurrent-non-existent": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "file/does/not/exist", Concurrent: true},
			errMsg: "no such file or directory",
		},
		"concurrent-int96": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "json", NoHeader: true, URI: "../../testdata/all-types.parquet", Concurrent: true, FailOnInt96: true},
			errMsg: "type INT96 which is not supported",
		},
		"concurrent-nested-csv": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 10, ReadPageSize: 10, SampleRatio: 0.5, Format: "csv", NoHeader: true, URI: "../../testdata/all-types.parquet", Concurrent: true},
			errMsg: "is not scalar type",
		},
		"encrypted-footer-no-key": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", URI: "../../testdata/encrypted-footer.parquet"},
			errMsg: "decryption key required for footer",
		},
		"encrypted-footer-wrong-key": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: &encWrongKey}, Skip: 0, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", URI: "../../testdata/encrypted-footer.parquet"},
			errMsg: "decrypt",
		},
		"encrypted-columns-missing-col-key": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey}, Skip: 0, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", URI: "../../testdata/encrypted-columns.parquet"},
			errMsg: "decryption key required for column",
		},
		"encrypted-aad-missing": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey, ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey}}, Skip: 0, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", URI: "../../testdata/encrypted-aad.parquet"},
			errMsg: "AAD prefix",
		},

		// good cases
		"default": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "good.parquet"},
			golden: "cat-good-json.json",
		},
		// These hold good.parquet's rows, one per row group; the second row group's chunks store a bad path.
		"corrupt-column-path": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "corrupt-column-path.parquet"},
			golden: "cat-good-json.json",
		},
		"swapped-column-paths": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "swapped-column-paths.parquet"},
			golden: "cat-good-json.json",
		},
		// Sibling columns shoe_brand and Shoe_brand share one Go name; up to v1.58.4 opening the file panicked.
		"case-colliding-columns": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "case-colliding-columns.parquet"},
			golden: "cat-case-colliding-columns.json",
		},
		// Up to v1.58.6, a UUID, FLOAT16, INTERVAL, GEOMETRY or BSON its physical type cannot store failed.
		"mismatched-annotations": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "mismatched-annotations.parquet"},
			golden: "cat-mismatched-annotations.json",
		},
		// Up to v1.58.4, a LIST or MAP of VARIANT failed and an absent group holding a VARIANT printed as present.
		"variant-layouts": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "variant-layouts.parquet"},
			golden: "cat-variant-layouts.json",
		},
		// Times annotated by converted type alone are UTC-adjusted.
		"legacy-time-types": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "legacy-time-types.parquet"},
			golden: "cat-legacy-time-types.json",
		},
		"limit-0": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "good.parquet"},
			golden: "cat-good-json.json",
		},
		"limit-2": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 2, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "good.parquet"},
			golden: "cat-good-json-limit-2.json",
		},
		"skip-2": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 2, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "good.parquet", Concurrent: true},
			golden: "cat-good-json-skip-2.json",
		},
		"skip-all": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 20, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "good.parquet"},
			golden: "empty-json.txt",
		},
		"sampling-0": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 0.0, Format: "json", NoHeader: false, URI: "good.parquet"},
			golden: "empty-json.txt",
		},
		"empty": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "empty.parquet"},
			golden: "empty-json.txt",
		},
		"zero-column": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 1, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "zero-column.parquet"},
			golden: "cat-zero-column.json",
		},
		"jsonl": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: false, URI: "good.parquet"},
			golden: "cat-good-jsonl.jsonl",
		},
		"max-page-size-at-largest-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: 41}, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: false, URI: "good.parquet"},
			golden: "cat-good-jsonl.jsonl",
		},
		"max-decompressed-size-at-largest-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 16}, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: false, URI: "good.parquet"},
			golden: "cat-good-jsonl.jsonl",
		},
		"large-decompressed-page-raised": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 512 << 20}, Skip: 0, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "large-decompressed-page.parquet"},
			golden: "cat-large-decompressed-page.jsonl",
		},
		"csv": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "csv", NoHeader: false, URI: "good.parquet"},
			golden: "cat-good-csv.txt",
		},
		"csv-no-header": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "csv", NoHeader: true, URI: "good.parquet"},
			golden: "cat-good-csv-no-header.txt",
		},
		"tsv": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "tsv", NoHeader: false, URI: "good.parquet"},
			golden: "cat-good-tsv.txt",
		},
		"tsv-no-header": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "tsv", NoHeader: true, URI: "good.parquet"},
			golden: "cat-good-tsv-no-header.txt",
		},
		"all-types": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "all-types.parquet"},
			golden: "cat-all-types.jsonl",
		},
		"geospatial-hex": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", GeoFormat: "hex", NoHeader: true, URI: "geospatial.parquet"},
			golden: "cat-geospatial-hex.jsonl",
		},
		"geospatial-base64": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", GeoFormat: "base64", NoHeader: true, URI: "geospatial.parquet"},
			golden: "cat-geospatial-base64.jsonl",
		},
		"geospatial-geojson": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "geospatial.parquet"},
			golden: "cat-geospatial-geojson.jsonl",
		},
		"geospatial-hybrid": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", GeoFormat: "hybrid", NoHeader: true, URI: "geospatial.parquet"},
			golden: "cat-geospatial-hybrid.jsonl",
		},
		"old-style-list": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "old-style-list.parquet"},
			golden: "cat-old-style-list.jsonl",
		},
		"nested-array": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "nested-array.parquet"},
			golden: "cat-nested-array.jsonl",
		},
		"list-map-layout": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "list-map-layout.parquet"},
			golden: "cat-list-map-layout.jsonl",
		},
		"map-key-types-raw": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, ValueMode: "raw", Format: "jsonl", NoHeader: true, URI: "map-key-types.parquet"},
			golden: "cat-map-key-types.jsonl",
		},
		"map-key-types": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "map-key-types.parquet"},
			golden: "cat-map-key-types.jsonl",
		},
		"struct-map-keys-raw": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, ValueMode: "raw", Format: "jsonl", NoHeader: true, URI: "struct-map-keys.parquet"},
			golden: "cat-struct-map-keys-raw.jsonl",
		},
		"struct-map-keys": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "struct-map-keys.parquet"},
			golden: "cat-struct-map-keys.jsonl",
		},
		"multi-row-groups": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "row-group.parquet"},
			golden: "cat-row-group.jsonl",
		},
		"skip-uneven-row-groups": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 3, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "row-group.parquet"},
			golden: "cat-row-group-skip-3.jsonl",
		},
		"skip-across-uneven-row-groups": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 18, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "row-group.parquet"},
			golden: "cat-row-group-skip-18.jsonl",
		},
		"dict-page": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "dict-page.parquet"},
			golden: "cat-dict-page.jsonl",
		},
		"high-compression": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "high-compression.parquet"},
			golden: "cat-high-compression.jsonl",
		},
		// The file is one page of 2M values, decoded 1,024 at a time.
		"high-compression-skip-into-page": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 1999998, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "high-compression.parquet"},
			golden: "cat-high-compression-skip-1999998.jsonl",
		},
		"high-compression-across-batch": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 1020, Limit: 10, ReadPageSize: 3, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "high-compression.parquet"},
			golden: "cat-high-compression-skip-1020-limit-10.jsonl",
		},
		"unknown-type": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "unknown-type.parquet"},
			golden: "cat-unknown-type.jsonl",
		},
		"unknown-type-raw": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "unknown-type.parquet", RawUnknown: true},
			golden: "cat-unknown-type-raw.jsonl",
		},
		// NaN and infinities have no JSON number form, so they come out as the
		// quoted strings import already accepts back.
		"non-finite-json": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "json", NoHeader: false, URI: "non-finite.parquet"},
			golden: "cat-non-finite.json",
		},
		"non-finite-jsonl": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "non-finite.parquet"},
			golden: "cat-non-finite.jsonl",
		},
		// Some writers mark the schema root REPEATED; rows must not come out
		// wrapped in one-element arrays.
		"repeated-root": {
			cmd:    Cmd{ReadOption: rOpt, Skip: 0, Limit: 0, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", NoHeader: true, URI: "repeated-root.parquet"},
			golden: "cat-repeated-root.jsonl",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			if tc.errMsg == "" {
				t.Parallel()
			}
			cmd := tc.cmd
			if tc.golden != "" {
				cmd.URI = "file://../../testdata/" + tc.cmd.URI
			}
			if tc.errMsg != "" {
				err := cmd.Run(context.Background())
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				stdout, stderr := testutils.CaptureStdoutStderr(func() {
					require.NoError(t, cmd.Run(context.Background()))
				})
				require.Equal(t, testutils.LoadExpected(t, "../../testdata/golden/"+tc.golden), stdout)
				require.Equal(t, "", stderr)
			}
		})
	}
}

// CSV and TSV spell NaN and infinities as JSON does, only unquoted; non-finite.parquet has columns they cannot print.
func TestCmdNonFiniteDelimited(t *testing.T) {
	type row struct {
		Dbl  float64 `parquet:"name=dbl, type=DOUBLE"`
		Flt  float32 `parquet:"name=flt, type=FLOAT"`
		Half []byte  `parquet:"name=half, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16"`
	}
	path := filepath.Join(t.TempDir(), "non-finite.parquet")
	fw, err := os.Create(path)
	require.NoError(t, err)
	pw, err := parquet.NewWriter[row](context.Background(), fw, parquet.WithNP(1))
	require.NoError(t, err)
	// FLOAT16 values are little-endian IEEE 754 half-precision bit patterns.
	for _, value := range []struct {
		float float64
		half  string
	}{{math.NaN(), "\x00\x7e"}, {math.Inf(1), "\x00\x7c"}, {math.Inf(-1), "\x00\xfc"}} {
		require.NoError(t, pw.Write(context.Background(), row{Dbl: value.float, Flt: float32(value.float), Half: []byte(value.half)}))
	}
	require.NoError(t, pw.CloseContext(context.Background()))
	require.NoError(t, fw.Close())

	testCases := map[string]string{
		"csv": "dbl,flt,half\nNaN,NaN,NaN\nInfinity,Infinity,Infinity\n-Infinity,-Infinity,-Infinity\n",
		"tsv": "dbl\tflt\thalf\nNaN\tNaN\tNaN\nInfinity\tInfinity\tInfinity\n-Infinity\t-Infinity\t-Infinity\n",
	}
	for format, want := range testCases {
		t.Run(format, func(t *testing.T) {
			stdout, stderr := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, Cmd{URI: path, Format: format, ReadPageSize: 10, SampleRatio: 1}.Run(context.Background()))
			})
			require.Equal(t, want, stdout)
			require.Equal(t, "", stderr)
		})
	}
}

func TestCmdEncrypted(t *testing.T) {
	columnKeys := []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey}
	testCases := map[string]struct {
		readOption pio.ReadOption
		uri        string
	}{
		"columns": {
			readOption: pio.ReadOption{
				FooterKey:  encFooterKey,
				ColumnKeys: columnKeys,
			},
			uri: "file://../../testdata/encrypted-columns.parquet",
		},
		"footer": {
			readOption: pio.ReadOption{
				FooterKey:  encFooterKey,
				ColumnKeys: columnKeys,
			},
			uri: "file://../../testdata/encrypted-footer.parquet",
		},
		"aad": {
			readOption: pio.ReadOption{
				FooterKey:  encFooterKey,
				ColumnKeys: columnKeys,
				AADPrefix:  encAADPrefix,
			},
			uri: "file://../../testdata/encrypted-aad.parquet",
		},
		"uniform": {
			readOption: pio.ReadOption{
				FooterKey: encFooterKey,
			},
			uri: "file://../../testdata/uniform-encryption.parquet",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cmd := Cmd{
				ReadOption:   tc.readOption,
				Limit:        1,
				ReadPageSize: 10,
				SampleRatio:  1.0,
				Format:       "jsonl",
				URI:          tc.uri,
			}

			stdout, stderr := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, cmd.Run(context.Background()))
			})
			require.Contains(t, stdout, `"double_field"`)
			require.Contains(t, stdout, `"float_field"`)
			require.Equal(t, "", stderr)
		})
	}
}

// Runs of 700 repeated values cross the decoder's 1,024-value batches and cat's read pages.
func TestCmdDeltaByteArrayRuns(t *testing.T) {
	testCases := map[string]struct {
		skip         int64
		limit        uint64
		readPageSize int
	}{
		"full":                {skip: 0, limit: 3000, readPageSize: 1000},
		"small-read-pages":    {skip: 0, limit: 3000, readPageSize: 7},
		"skip-across-batch":   {skip: 1020, limit: 10, readPageSize: 3},
		"skip-into-later-run": {skip: 2047, limit: 800, readPageSize: 100},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cmd := Cmd{
				Skip:         tc.skip,
				Limit:        tc.limit,
				ReadPageSize: tc.readPageSize,
				SampleRatio:  1.0,
				Format:       "jsonl",
				URI:          "../../testdata/delta-byte-array-runs.parquet",
			}
			var want strings.Builder
			for i := tc.skip; i < min(tc.skip+int64(tc.limit), 3000); i++ {
				want.WriteString(`{"value":"` + strings.Repeat(string(rune('a'+i/700)), 1000) + `"}` + "\n")
			}
			require.Equal(t, want.String(), testutils.CommandStdout(t, cmd))
		})
	}
}

// Repeated values share one string, so 300 MB of them stay within the default batch budget.
func TestCmdRepeatedDeltaByteArray(t *testing.T) {
	cmd := Cmd{Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl", URI: "../../testdata/delta-byte-array-repeat.parquet"}
	stdout := testutils.CommandStdout(t, cmd)
	require.Equal(t, `{"value":"`+strings.Repeat("x", 300*1024)+`"}`, strings.TrimSpace(stdout))
}

// A one-row read still decodes the first batch of 1,024 values, so it hits the batch budget.
func TestCmdRaisedDecodedBatchLimit(t *testing.T) {
	for name, limit := range map[string]int64{"raised": 512 << 20, "disabled": -1} {
		t.Run(name, func(t *testing.T) {
			cmd := Cmd{
				ReadOption:   pio.ReadOption{MaxDecodedBatchBytes: limit},
				Limit:        1,
				ReadPageSize: 10,
				SampleRatio:  1.0,
				Format:       "jsonl",
				URI:          "../../testdata/delta-byte-array-bomb.parquet",
			}
			stdout := testutils.CommandStdout(t, cmd)
			require.Equal(t, `{"value":"`+strings.Repeat("x", 512)+`"}`, strings.TrimSpace(stdout))
		})
	}
}

// The page decompresses to 64 MiB but declares 2 MiB; disabling the limit must not lift that cap.
// Not parallel, so the allocation count covers this command alone.
func TestCmdUnderstatedPageSize(t *testing.T) {
	cmd := Cmd{
		ReadOption:   pio.ReadOption{MaxDecompressedSize: -1},
		Limit:        1,
		ReadPageSize: 10,
		SampleRatio:  1.0,
		Format:       "jsonl",
		URI:          "../../testdata/understated-page-size.parquet",
	}
	var runErr error
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _ = testutils.CaptureStdoutStderr(func() {
		runErr = cmd.Run(context.Background())
	})
	runtime.ReadMemStats(&after)
	require.ErrorContains(t, runErr, "exceeds declared page size 2097152")
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(32<<20))
}

func TestCmdTruncatedColumnChunk(t *testing.T) {
	cmd := Cmd{
		ReadPageSize: 10,
		SampleRatio:  1.0,
		Format:       "jsonl",
		URI:          writeTruncatedColumnChunk(t),
	}

	var runErr error
	stdout, stderr := testutils.CaptureStdoutStderr(func() {
		runErr = cmd.Run(context.Background())
	})

	require.ErrorContains(t, runErr, "truncated column chunk")
	require.Empty(t, strings.TrimSpace(stdout))
	require.Empty(t, stderr)
}

func TestCmdEncoder(t *testing.T) {
	rOpt := pio.ReadOption{}

	testCases := map[string]struct {
		setup       func(t *testing.T) (context.Context, context.CancelFunc, chan any, chan encodedRow, *pio.ParquetReader, []string)
		wantErr     bool
		errContains string
	}{
		"context-cancelled-in-main-loop": {
			setup: func(t *testing.T) (context.Context, context.CancelFunc, chan any, chan encodedRow, *pio.ParquetReader, []string) {
				// Create a context that we can cancel
				ctx, cancel := context.WithCancel(context.Background())

				// Create channels
				rowChan := make(chan any, 10)
				outputChan := make(chan encodedRow, 10)

				// Open a test parquet file
				fileReader, err := pio.NewParquetFileReader(context.Background(), "file://../../testdata/good.parquet", rOpt)
				require.NoError(t, err)

				// Populate rowChan with some data, then cancel context
				rows := make([]any, 1)
				_, err = fileReader.Read(context.Background(), rows)
				require.NoError(t, err)

				// Send one row and then cancel
				rowChan <- rows[0]
				cancel() // Cancel the context immediately

				return ctx, cancel, rowChan, outputChan, fileReader, nil
			},
			wantErr:     true,
			errContains: "context canceled",
		},
		"context-cancelled-before-send": {
			setup: func(t *testing.T) (context.Context, context.CancelFunc, chan any, chan encodedRow, *pio.ParquetReader, []string) {
				// Create a context that we can cancel
				ctx, cancel := context.WithCancel(context.Background())

				// Create channels
				rowChan := make(chan any, 10)
				outputChan := make(chan encodedRow, 1) // Small buffer to test the send path

				// Open a test parquet file
				fileReader, err := pio.NewParquetFileReader(context.Background(), "file://../../testdata/good.parquet", rOpt)
				require.NoError(t, err)

				// Populate rowChan with data
				rows := make([]any, 1)
				_, err = fileReader.Read(context.Background(), rows)
				require.NoError(t, err)

				// Fill output channel to block sending
				outputChan <- encodedRow{}

				// Send row to process
				rowChan <- rows[0]

				// Cancel before the encoder can send to outputChan
				cancel()

				return ctx, cancel, rowChan, outputChan, fileReader, nil
			},
			wantErr:     true,
			errContains: "context canceled",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel, rowChan, outputChan, fileReader, fieldList := tc.setup(t)
			defer cancel()
			defer func() { _ = fileReader.PFile.Close() }()

			cmd := Cmd{
				Format: "json",
			}

			err := cmd.encoder(ctx, rowChan, outputChan, newOutputBudget(maxOutputBytes), fileReader.SchemaHandler, fieldList, nil)

			if tc.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errContains)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// headerlessReader fails every page header lookup; in cat's path only page encodings need one.
type headerlessReader struct {
	pio.Reader
}

func (headerlessReader) GetFirstDataPageHeader(context.Context, int32, int32) (*parquet.PageHeaderInfo, error) {
	return nil, errors.New("page header lookup")
}

// writeGarbledBloomFilters copies uri with every bloom filter header overwritten, so sizing one fails.
func writeGarbledBloomFilters(t *testing.T, uri string) string {
	t.Helper()
	data, err := os.ReadFile(uri)
	require.NoError(t, err)
	fileReader, err := pio.NewParquetFileReader(context.Background(), uri, pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(fileReader)

	garbled := 0
	for _, rowGroup := range fileReader.Footer.RowGroups {
		for _, column := range rowGroup.Columns {
			if column.MetaData.IsSetBloomFilterOffset() {
				copy(data[column.MetaData.GetBloomFilterOffset():], bytes.Repeat([]byte{0xff}, 16))
				garbled++
			}
		}
	}
	require.Positive(t, garbled)
	path := filepath.Join(t.TempDir(), "garbled.parquet")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

func TestOutputRowsSkipsUnusedSchemaMetadata(t *testing.T) {
	// cat outputs neither encoding nor bloom filters, so it must not fail when it cannot read either.
	fixtures := map[string]struct {
		uri     string
		skipped pschema.SchemaOption // what makes a schema tree read only the unreadable metadata
	}{
		"plain":        {"../../testdata/good.parquet", pschema.SchemaOption{SkipBloomFilter: true}},
		"bloom-filter": {writeGarbledBloomFilters(t, "../../testdata/bloom-filter.parquet"), pschema.SchemaOption{SkipPageEncoding: true}},
	}

	for name, fixture := range fixtures {
		for _, format := range []string{"json", "csv"} {
			t.Run(name+"/"+format, func(t *testing.T) {
				fileReader, err := pio.NewParquetFileReader(context.Background(), fixture.uri, pio.ReadOption{})
				require.NoError(t, err)
				defer func() { require.NoError(t, fileReader.PFile.Close()) }()
				fileReader.Reader = headerlessReader{fileReader.Reader}

				_, err = pschema.NewSchemaTree(context.Background(), fileReader, fixture.skipped)
				require.Error(t, err, "the fixture must make reading that metadata fail")

				cmd := Cmd{Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: format}
				stdout, stderr := testutils.CaptureStdoutStderr(func() {
					require.NoError(t, cmd.outputRows(context.Background(), fileReader, os.Stdout))
				})
				require.NotEmpty(t, strings.TrimSpace(stdout))
				require.Empty(t, stderr)
			})
		}
	}
}

func TestOutputRowsSkipRowsError(t *testing.T) {
	fileReader, err := pio.NewParquetFileReader(context.Background(), "../../testdata/good.parquet", pio.ReadOption{})
	require.NoError(t, err)
	defer func() { require.NoError(t, fileReader.PFile.Close()) }()

	// Building the schema tree reads nothing now, so skipping rows is the first
	// step a cancelled context can fail.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	cmd := Cmd{Skip: 1, Limit: 1, ReadPageSize: 10, SampleRatio: 1.0, Format: "jsonl"}
	stdout, stderr := testutils.CaptureStdoutStderr(func() {
		require.ErrorIs(t, cmd.outputRows(ctx, fileReader, os.Stdout), context.Canceled)
	})
	require.Empty(t, strings.TrimSpace(stdout))
	require.Empty(t, stderr)
}

func TestNullifyUnknownColumnsIgnoresNonMapRow(t *testing.T) {
	nullifyUnknownCols("row", map[string]struct{}{"unknown": {}})
}

func TestCmdEncoderRejectsUnsupportedFormat(t *testing.T) {
	fileReader, err := pio.NewParquetFileReader(context.Background(), "file://../../testdata/good.parquet", pio.ReadOption{})
	require.NoError(t, err)
	defer func() { require.NoError(t, fileReader.PFile.Close()) }()

	rows := make([]any, 1)
	_, err = fileReader.Read(context.Background(), rows)
	require.NoError(t, err)
	rowChan := make(chan any, 1)
	rowChan <- rows[0]

	err = (Cmd{Format: "unsupported"}).encoder(
		context.Background(), rowChan, make(chan encodedRow, 1), newOutputBudget(maxOutputBytes), fileReader.SchemaHandler, nil, nil,
	)
	require.ErrorContains(t, err, "unsupported format: [unsupported]")
}

func TestOutputRowsHeader(t *testing.T) {
	testCases := map[string]struct {
		cmd  Cmd
		want string
	}{
		"csv":       {Cmd{Format: "csv"}, "shoe_brand,shoe_name\n"},
		"tsv":       {Cmd{Format: "tsv"}, "shoe_brand\tshoe_name\n"},
		"no-header": {Cmd{Format: "csv", NoHeader: true}, ""},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			fileReader, err := pio.NewParquetFileReader(context.Background(), "../../testdata/good.parquet", pio.ReadOption{})
			require.NoError(t, err)
			defer func() { require.NoError(t, fileReader.PFile.Close()) }()

			// No rows, so the header is the only output.
			tc.cmd.ReadPageSize, tc.cmd.SampleRatio = 10, 1.0
			var output bytes.Buffer
			require.NoError(t, tc.cmd.outputRows(context.Background(), fileReader, &output))
			require.Equal(t, tc.want+"\n", output.String())
		})
	}
}

func TestOutputRowsHeaderWriteError(t *testing.T) {
	fileReader, err := pio.NewParquetFileReader(context.Background(), "../../testdata/good.parquet", pio.ReadOption{})
	require.NoError(t, err)
	defer func() { require.NoError(t, fileReader.PFile.Close()) }()

	want := errors.New("write failed")
	cmd := Cmd{Format: "csv", ReadPageSize: 10, SampleRatio: 1.0}
	require.ErrorIs(t, cmd.outputRows(context.Background(), fileReader, &failingOutput{failAt: 1, err: want}), want)
}

func BenchmarkCatCmd(b *testing.B) {
	// savedStdout, savedStderr := os.Stdout, os.Stderr
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0o666)
	if err != nil {
		b.Fatal(err)
	}
	os.Stdout = devNull
	defer func() {
		// os.Stdout, os.Stderr = savedStdout, savedStderr
		// _ = devNull.Close()
	}()

	cmd := Cmd{
		ReadOption:   pio.ReadOption{},
		ReadPageSize: 1000,
		SampleRatio:  1.0,
		Format:       "jsonl",
		URI:          "../../build/benchmark.parquet",
	}
	// Warm up the Go runtime before actual benchmark
	for range 10 {
		_ = cmd.Run(context.Background())
	}

	b.Run("default", func(b *testing.B) {
		for b.Loop() {
			require.NoError(b, cmd.Run(context.Background()))
		}
	})

	cmd.Concurrent = true
	b.Run("concurrent", func(b *testing.B) {
		for b.Loop() {
			require.NoError(b, cmd.Run(context.Background()))
		}
	})

	cmd.Format = "csv"
	cmd.URI = "../../build/flat.parquet"
	cmd.Concurrent = true
	b.Run("csv", func(b *testing.B) {
		for b.Loop() {
			require.NoError(b, cmd.Run(context.Background()))
		}
	})
}

func TestMapToStrList(t *testing.T) {
	testCases := map[string]struct {
		flatValues map[string]any
		fieldList  []string
		expected   []string
	}{
		"all-present": {
			flatValues: map[string]any{"a": "x", "b": int64(2), "c": nil},
			fieldList:  []string{"a", "b", "c"},
			expected:   []string{"x", "2", ""},
		},
		"reordered": {
			flatValues: map[string]any{"a": "x", "b": "y"},
			fieldList:  []string{"b", "a"},
			expected:   []string{"y", "x"},
		},
		// output slice must be sized by the header field list, not the row map;
		// a row map with fewer keys than fields must not panic.
		"fewer-map-keys": {
			flatValues: map[string]any{"a": "x"},
			fieldList:  []string{"a", "b", "c"},
			expected:   []string{"x", "", ""},
		},
		"empty-field-list": {
			flatValues: map[string]any{"a": "x"},
			fieldList:  []string{},
			expected:   []string{},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, mapToStrList(tc.flatValues, tc.fieldList))
		})
	}
}
