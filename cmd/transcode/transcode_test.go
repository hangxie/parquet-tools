package transcode

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-tools/parquet-go/format"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/cat"
	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	"github.com/hangxie/parquet-tools/cmd/schema"

	pio "github.com/hangxie/parquet-tools/io"
	pschema "github.com/hangxie/parquet-tools/schema"
)

var (
	transcodeEncryptionFooterKey      = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
	transcodeEncryptionOtherFooterKey = new("YWJjZGVmMDEyMzQ1Njc4OQ==")
	transcodeEncryptionColumnKey      = "MTIzNDU2Nzg5MDEyMzQ1MA=="
)

func transcodeTestCatCmd(uri string, option pio.ReadOption) cat.Cmd {
	return cat.Cmd{
		ReadOption:   option,
		ReadPageSize: 1000,
		SampleRatio:  1.0,
		Format:       "json",
		GeoFormat:    "geojson",
		URI:          uri,
	}
}

func TestCmd(t *testing.T) {
	t.Run("error", testCmdError)
	t.Run("good", testCmdGood)
	t.Run("verify-data", testCmdVerifyData)
	t.Run("verify-non-finite", testCmdVerifyNonFinite)
	t.Run("verify-signed-zero", testCmdVerifySignedZero)
	t.Run("compression-level", testCmdCompressionLevel)
	t.Run("schema-modification", testCmdSchemaModification)
	t.Run("page-sizes", testCmdPageSizes)
	t.Run("edge-cases", testCmdEdgeCases)
	t.Run("field-encoding", testCmdFieldEncoding)
	t.Run("field-compression", testCmdFieldCompression)
	t.Run("field-encoding-and-compression", testCmdFieldEncodingAndCompression)
	t.Run("preserves-encodings-override", testCmdPreservesEncodingsOverride)
	t.Run("overrides-encoding-when-specified", testCmdOverridesEncodingWhenSpecified)
	t.Run("preserves-encodings-with-compression-change", testCmdPreservesEncodingsWithCompressionChange)
	t.Run("preserves-encodings-with-data-page-version-change", testCmdPreservesEncodingsWithDataPageVersionChange)
	t.Run("field-bloom-filter", testCmdFieldBloomFilter)
	t.Run("decrypt-encrypted", testCmdDecryptEncrypted)
	t.Run("encrypt-writer", testCmdEncryptWriter)
	t.Run("encrypt-writer-errors", testCmdEncryptWriterErrors)
	t.Run("verify-variant-nulls", testCmdVerifyVariantNulls)
}

func testCmdError(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	testCases := map[string]struct {
		cmd    Cmd
		errMsg string
	}{
		"pagesize-too-small": {
			Cmd{ReadOption: rOpt, WriteOption: wOpt, ReadPageSize: 0, Source: "../../testdata/good.parquet", URI: "dummy"},
			"invalid read page size",
		},
		"source-unknown-physical-type": {
			Cmd{ReadOption: rOpt, WriteOption: wOpt, ReadPageSize: 10, Source: "../../testdata/PARQUET-1481.parquet", URI: "dummy"},
			"unknown physical type",
		},
		"source-non-existent": {
			Cmd{ReadOption: rOpt, WriteOption: wOpt, ReadPageSize: 10, Source: "does/not/exist", URI: "dummy"},
			"no such file or directory",
		},
		"source-not-parquet": {
			Cmd{ReadOption: rOpt, WriteOption: wOpt, ReadPageSize: 10, Source: "../../testdata/not-a-parquet-file", URI: "dummy"},
			"failed to read from",
		},
		"target-file": {
			Cmd{ReadOption: rOpt, WriteOption: wOpt, ReadPageSize: 10, Source: "../../testdata/good.parquet", URI: "://uri"},
			"unable to parse file location",
		},
		"target-write": {
			Cmd{ReadOption: rOpt, WriteOption: wOpt, ReadPageSize: 10, Source: "../../testdata/good.parquet", URI: "s3://target/target.parquet"},
			"failed to close",
		},
		"fail-on-int96": {
			Cmd{FailOnInt96: true, ReadOption: rOpt, WriteOption: wOpt, ReadPageSize: 10, Source: "../../testdata/all-types.parquet", URI: filepath.Join(tempDir, "dummy")},
			"has type INT96 which is not supported",
		},
		"target-compression": {Cmd{ReadOption: rOpt, WriteOption: pio.WriteOption{
			CompressionCodec: "INVALID",
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		}, ReadPageSize: 10, Source: "../../testdata/good.parquet", URI: filepath.Join(tempDir, "dummy")}, "not a valid CompressionCode"},
		"field-delimiter": {Cmd{ReadOption: rOpt, WriteOption: wOpt, ReadPageSize: 10, FieldDelimiter: "::", Source: "../../testdata/good.parquet", URI: "dummy"}, "field delimiter must be a single character"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := tc.cmd.Run(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func testCmdGood(t *testing.T) {
	rOpt := pio.ReadOption{}
	testCases := map[string]struct {
		source          string
		compression     string
		dataPageVersion int32
		omitStats       string
		rowCount        int64
	}{
		"good-gzip": {
			"good.parquet",
			"GZIP",
			1,
			"",
			3,
		},
		"good-zstd": {
			"good.parquet",
			"ZSTD",
			1,
			"",
			3,
		},
		"good-uncompressed": {
			"good.parquet",
			"UNCOMPRESSED",
			1,
			"",
			3,
		},
		"good-lz4": {
			"good.parquet",
			"LZ4",
			1,
			"",
			3,
		},
		"good-brotli": {
			"good.parquet",
			"BROTLI",
			1,
			"",
			3,
		},
		"all-types-gzip": {
			"all-types.parquet",
			"GZIP",
			1,
			"",
			5,
		},
		"all-types-zstd": {
			"all-types.parquet",
			"ZSTD",
			1,
			"",
			5,
		},
		"all-types-brotli": {
			"all-types.parquet",
			"BROTLI",
			1,
			"",
			5,
		},
		"empty-gzip": {
			"empty.parquet",
			"GZIP",
			1,
			"",
			0,
		},
		"zero-column-gzip": {
			"zero-column.parquet",
			"GZIP",
			1,
			"",
			3,
		},
		"good-v2": {
			"good.parquet",
			"SNAPPY",
			2,
			"",
			3,
		},
		"all-types-v2-zstd": {
			"all-types.parquet",
			"ZSTD",
			2,
			"",
			5,
		},
		"good-v2-brotli": {
			"good.parquet",
			"BROTLI",
			2,
			"",
			3,
		},
		"good-stats-true": {
			"good.parquet",
			"SNAPPY",
			1,
			"true",
			3,
		},
		"good-stats-false": {
			"good.parquet",
			"SNAPPY",
			1,
			"false",
			3,
		},
		"good-all-options": {
			"good.parquet",
			"ZSTD",
			2,
			"true",
			3,
		},
	}
	tempDir := t.TempDir()

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			wOpt := pio.WriteOption{
				CompressionCodec: tc.compression,
				DataPageVersion:  tc.dataPageVersion,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
			}
			cmd := Cmd{
				OmitStats:    tc.omitStats,
				ReadOption:   rOpt,
				WriteOption:  wOpt,
				ReadPageSize: 10,
				Source:       filepath.Join("..", "..", "testdata", tc.source),
				URI:          filepath.Join(tempDir, name+".parquet"),
			}
			err := cmd.Run(context.Background())
			require.NoError(t, err)

			// Verify the output file exists and has the correct row count
			reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
			require.NoError(t, err)
			rowCount := reader.NumRows()
			_ = reader.PFile.Close()
			require.Equal(t, tc.rowCount, rowCount)

			// Verify the file size (compression should make a difference)
			fileInfo, err := os.Stat(cmd.URI)
			require.NoError(t, err)
			require.Greater(t, fileInfo.Size(), int64(0))

			// Verify schema structure remains the same
			require.True(t, testutils.HasSameSchema(cmd.Source, cmd.URI))
			require.Empty(t, testutils.ChunkPathMismatches(t, cmd.URI))
		})
	}
}

func testCmdVerifyData(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "ZSTD",
		DataPageVersion:  1,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	testCases := map[string]struct {
		source     string
		sameSchema bool
		golden     string
	}{
		"good": {"good.parquet", true, "cat-good-json.json"},
		// The writer renames LIST wrappers to list and annotates by converted type.
		"list-map-layout": {"list-map-layout.parquet", false, ""},
		// Both hold good.parquet's rows. Their second row's chunks store a corrupt path in one and
		// swapped paths in the other, which a reader matching chunks by stored path fails on or swaps.
		"corrupt-column-path":  {"corrupt-column-path.parquet", true, "cat-good-json.json"},
		"swapped-column-paths": {"swapped-column-paths.parquet", true, "cat-good-json.json"},
		// Sibling columns shoe_brand and Shoe_brand share one Go name; up to v1.58.4 opening the file panicked.
		"case-colliding-columns": {"case-colliding-columns.parquet", true, "cat-case-colliding-columns.json"},
		// Up to v1.58.4, an OPTIONAL VARIANT failed to write, and a LIST or MAP of VARIANT to read.
		"variant-layouts": {"variant-layouts.parquet", true, "cat-variant-layouts.json"},
		// Times annotated by converted type alone gain a UTC-adjusted logical type; up to v1.58.4 a local one.
		"legacy-time-types": {"legacy-time-types.parquet", false, "cat-legacy-time-types.json"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cmd := Cmd{
				ReadOption:   rOpt,
				WriteOption:  wOpt,
				ReadPageSize: 100,
				Source:       "../../testdata/" + tc.source,
				URI:          filepath.Join(tempDir, tc.source),
			}
			require.NoError(t, cmd.Run(context.Background()))

			// Verify the data is the same by using cat command
			catOriginal := cat.Cmd{
				ReadOption:   rOpt,
				ReadPageSize: 1000,
				SampleRatio:  1.0,
				Format:       "json",
				GeoFormat:    "geojson",
				URI:          cmd.Source,
			}
			catTranscoded := catOriginal
			catTranscoded.URI = cmd.URI

			originalOutput, _ := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, catOriginal.Run(context.Background()))
			})
			transcodedOutput, _ := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, catTranscoded.Run(context.Background()))
			})

			require.Equal(t, originalOutput, transcodedOutput)
			if tc.golden != "" {
				require.Equal(t, testutils.LoadExpected(t, "../../testdata/golden/"+tc.golden), transcodedOutput)
			}
			require.Equal(t, tc.sameSchema, testutils.HasSameSchema(cmd.Source, cmd.URI))
			require.Empty(t, testutils.ChunkPathMismatches(t, cmd.URI))
			// Only legacy-time-types.parquet gains logical types; every other fixture keeps its annotations.
			wantTimes := testutils.TimeAnnotations(t, cmd.Source)
			if tc.source == "legacy-time-types.parquet" {
				wantTimes = testutils.LegacyTimeTypesWritten
			}
			require.Equal(t, wantTimes, testutils.TimeAnnotations(t, cmd.URI))
		})
	}
}

// Transcoding rewrites every value through the reader and writer, so NaN and
// the infinities have to survive the trip byte for byte.
func testCmdVerifyNonFinite(t *testing.T) {
	rOpt := pio.ReadOption{}
	tempDir := t.TempDir()
	const source = "../../testdata/non-finite.parquet"

	cmd := Cmd{
		ReadOption: rOpt,
		WriteOption: pio.WriteOption{
			CompressionCodec: "ZSTD",
			DataPageVersion:  1,
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		},
		ReadPageSize: 100,
		Source:       source,
		URI:          filepath.Join(tempDir, "non-finite.parquet"),
	}
	require.NoError(t, cmd.Run(context.Background()))

	catSource := transcodeTestCatCmd(source, rOpt)
	catTarget := transcodeTestCatCmd(cmd.URI, rOpt)

	sourceOutput, _ := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, catSource.Run(context.Background()))
	})
	targetOutput, _ := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, catTarget.Run(context.Background()))
	})

	require.Equal(t, testutils.LoadExpected(t, "../../testdata/golden/cat-non-finite.json"), sourceOutput)
	require.Equal(t, sourceOutput, targetOutput)
	require.True(t, testutils.HasSameSchema(cmd.Source, cmd.URI))
}

// Up to v1.58.4, a float dictionary kept only the first sign of zero it saw.
func testCmdVerifySignedZero(t *testing.T) {
	rOpt := pio.ReadOption{}
	tempDir := t.TempDir()
	source := filepath.Join(tempDir, "plain.parquet")
	pw, err := pio.NewJSONWriter(context.Background(), source, pio.WriteOption{CompressionCodec: "SNAPPY", DataPageVersion: 1},
		`{"Tag":"name=root","Fields":[{"Tag":"name=D, type=DOUBLE, encoding=PLAIN"},{"Tag":"name=F, type=FLOAT, encoding=PLAIN"}]}`)
	require.NoError(t, err)
	for _, row := range []string{`{"D":0.0,"F":0.0}`, `{"D":-0.0,"F":-0.0}`} {
		require.NoError(t, pw.Write(context.Background(), []byte(row)))
	}
	require.NoError(t, pio.FinishWrite(context.Background(), pw, source))

	cmd := Cmd{
		ReadOption:    rOpt,
		WriteOption:   pio.WriteOption{CompressionCodec: "SNAPPY", DataPageVersion: 1},
		ReadPageSize:  100,
		Source:        source,
		URI:           filepath.Join(tempDir, "dictionary.parquet"),
		FieldEncoding: []string{"D=RLE_DICTIONARY", "F=RLE_DICTIONARY"},
	}
	require.NoError(t, cmd.Run(context.Background()))

	cat := transcodeTestCatCmd(cmd.URI, rOpt)
	cat.Format = "jsonl"
	require.Equal(t, "{\"D\":0,\"F\":0}\n{\"D\":-0,\"F\":-0}\n", testutils.CommandStdout(t, cat))
}

func testCmdCompressionLevel(t *testing.T) {
	rOpt := pio.ReadOption{}
	source := "../../testdata/good.parquet"
	testCases := map[string]struct {
		compression string
		level       []string
		errMsg      string
	}{
		"lz4-level-0":     {"LZ4", []string{"LZ4=0"}, ""},
		"lz4-level-1":     {"LZ4", []string{"LZ4=1"}, ""},
		"lz4-level-9":     {"LZ4", []string{"LZ4=9"}, ""},
		"lz4-raw-level-0": {"LZ4_RAW", []string{"LZ4_RAW=0"}, ""},
		"lz4-level-neg":   {"LZ4", []string{"LZ4=-1"}, "out of range for [LZ4]: expected 0-9"},
		"lz4-level-10":    {"LZ4", []string{"LZ4=10"}, "out of range for [LZ4]: expected 0-9"},
	}

	tempDir := t.TempDir()
	original, _ := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, transcodeTestCatCmd(source, rOpt).Run(context.Background()))
	})

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cmd := Cmd{
				ReadOption: rOpt,
				WriteOption: pio.WriteOption{
					CompressionCodec: tc.compression,
					CompressionLevel: tc.level,
					DataPageVersion:  1,
					PageSize:         1024 * 1024,
					RowGroupSize:     128 * 1024 * 1024,
				},
				ReadPageSize: 10,
				Source:       source,
				URI:          filepath.Join(tempDir, name+".parquet"),
			}

			err := cmd.Run(context.Background())
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)

			// Reading the rows back proves the level reached the codec and that what it
			// wrote decompresses, which the row count in the footer alone would not show.
			transcoded, _ := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, transcodeTestCatCmd(cmd.URI, rOpt).Run(context.Background()))
			})
			require.Equal(t, original, transcoded)
		})
	}
}

func testCmdSchemaModification(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		DataPageVersion:  1,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	cmd := Cmd{
		ReadOption:   rOpt,
		WriteOption:  wOpt,
		ReadPageSize: 10,
		Source:       "../../testdata/good.parquet",
		URI:          filepath.Join(tempDir, "no-mods.parquet"),
	}

	err := cmd.Run(context.Background())
	require.NoError(t, err)

	// Verify output file
	reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
	require.NoError(t, err)
	defer func() {
		_ = reader.PFile.Close()
	}()
	require.Equal(t, int64(3), reader.NumRows())
	require.True(t, testutils.HasSameSchema(cmd.Source, cmd.URI))
}

func testCmdPageSizes(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		DataPageVersion:  1,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	pageSizes := []int{1, 5, 10, 100, 1000}
	for _, pageSize := range pageSizes {
		t.Run(fmt.Sprintf("pagesize-%d", pageSize), func(t *testing.T) {
			cmd := Cmd{
				ReadOption:   rOpt,
				WriteOption:  wOpt,
				ReadPageSize: pageSize,
				Source:       "../../testdata/all-types.parquet",
				URI:          filepath.Join(tempDir, fmt.Sprintf("pagesize-%d.parquet", pageSize)),
			}
			err := cmd.Run(context.Background())
			require.NoError(t, err)

			// Verify the data is correct
			reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
			require.NoError(t, err)
			require.Equal(t, int64(5), reader.NumRows())
			_ = reader.PFile.Close()
		})
	}
}

func testCmdEdgeCases(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		DataPageVersion:  1,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	wOptV2 := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		DataPageVersion:  2,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	testCases := []struct {
		name   string
		cmd    Cmd
		errMsg string
	}{
		{
			name: "empty file",
			cmd: Cmd{
				ReadOption:   rOpt,
				WriteOption:  wOpt,
				ReadPageSize: 10,
				Source:       "../../testdata/empty.parquet",
				URI:          filepath.Join(tempDir, "empty-out.parquet"),
			},
		},
		{
			name: "large page size",
			cmd: Cmd{
				ReadOption:   rOpt,
				WriteOption:  wOpt,
				ReadPageSize: 10000,
				Source:       "../../testdata/good.parquet",
				URI:          filepath.Join(tempDir, "large-page.parquet"),
			},
		},
		{
			name: "all stats options",
			cmd: Cmd{
				OmitStats:    "false",
				ReadOption:   rOpt,
				WriteOption:  wOptV2,
				ReadPageSize: 10,
				Source:       "../../testdata/good.parquet",
				URI:          filepath.Join(tempDir, "all-opts.parquet"),
			},
		},
		{
			name: "multiple compression types",
			cmd: Cmd{
				ReadOption: rOpt,
				WriteOption: pio.WriteOption{
					CompressionCodec: "LZ4_RAW",
					PageSize:         1024 * 1024,
					RowGroupSize:     128 * 1024 * 1024,
				},
				ReadPageSize: 10,
				Source:       "../../testdata/good.parquet",
				URI:          filepath.Join(tempDir, "lz4-raw.parquet"),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cmd.Run(context.Background())
			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func testCmdFieldEncoding(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		DataPageVersion:  1,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	testCases := []struct {
		name            string
		source          string
		fieldEncoding   []string
		errMsg          string
		dataPageVersion int32
	}{
		{
			name:            "single field encoding",
			source:          "good.parquet",
			fieldEncoding:   []string{"shoe_brand=DELTA_BYTE_ARRAY"},
			dataPageVersion: 2,
		},
		{
			name:            "multiple field encodings",
			source:          "good.parquet",
			fieldEncoding:   []string{"shoe_brand=DELTA_BYTE_ARRAY", "shoe_name=PLAIN"},
			dataPageVersion: 2,
		},
		{
			name:            "field encoding with global encoding",
			source:          "good.parquet",
			fieldEncoding:   []string{"shoe_brand=DELTA_LENGTH_BYTE_ARRAY"},
			dataPageVersion: 2,
		},
		{
			name:          "incompatible encoding fails",
			source:        "good.parquet",
			fieldEncoding: []string{"shoe_brand=RLE"}, // RLE only works with BOOLEAN, not BYTE_ARRAY
			errMsg:        "not compatible with field",
		},
		{
			name:          "boolean dictionary encoding fails",
			source:        "all-types.parquet",
			fieldEncoding: []string{"Bool=RLE_DICTIONARY"}, // Arrow cannot decode a BOOLEAN dictionary
			errMsg:        "dictionary encoding is not supported for BOOLEAN",
		},
		{
			name:          "invalid field encoding format",
			source:        "good.parquet",
			fieldEncoding: []string{"invalid-format"},
			errMsg:        "invalid field encoding format",
		},
		{
			name:          "invalid encoding name",
			source:        "good.parquet",
			fieldEncoding: []string{"shoe_brand=NOT_A_REAL_ENCODING"},
			errMsg:        "invalid encoding",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := wOpt
			if tc.dataPageVersion != 0 {
				opts.DataPageVersion = tc.dataPageVersion
			}
			cmd := Cmd{
				FieldEncoding: tc.fieldEncoding,
				ReadOption:    rOpt,
				WriteOption:   opts,
				ReadPageSize:  10,
				Source:        filepath.Join("..", "..", "testdata", tc.source),
				URI:           filepath.Join(tempDir, tc.name+".parquet"),
			}

			err := cmd.Run(context.Background())

			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				require.NoError(t, err)

				// Verify output file exists and has correct row count
				reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
				require.NoError(t, err)
				require.Equal(t, int64(3), reader.NumRows())
				_ = reader.PFile.Close()
			}
		})
	}
}

func testCmdFieldCompression(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		DataPageVersion:  1,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	testCases := []struct {
		name             string
		source           string
		fieldCompression []string
		errMsg           string
	}{
		{
			name:             "single field compression",
			source:           "good.parquet",
			fieldCompression: []string{"shoe_brand=ZSTD"},
		},
		{
			name:             "multiple field compressions",
			source:           "good.parquet",
			fieldCompression: []string{"shoe_brand=ZSTD", "shoe_name=GZIP"},
		},
		{
			name:             "uncompressed field",
			source:           "good.parquet",
			fieldCompression: []string{"shoe_brand=UNCOMPRESSED"},
		},
		{
			name:             "all compression codecs",
			source:           "good.parquet",
			fieldCompression: []string{"shoe_brand=SNAPPY"},
		},
		{
			name:             "invalid field compression format",
			source:           "good.parquet",
			fieldCompression: []string{"invalid-format"},
			errMsg:           "invalid field compression format",
		},
		{
			name:             "invalid compression codec",
			source:           "good.parquet",
			fieldCompression: []string{"shoe_brand=NOT_A_REAL_CODEC"},
			errMsg:           "invalid compression codec",
		},
		{
			name:             "empty field path",
			source:           "good.parquet",
			fieldCompression: []string{"=ZSTD"},
			errMsg:           "empty field path",
		},
		{
			name:             "empty compression codec",
			source:           "good.parquet",
			fieldCompression: []string{"shoe_brand="},
			errMsg:           "empty compression codec",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := Cmd{
				FieldCompression: tc.fieldCompression,
				ReadOption:       rOpt,
				WriteOption:      wOpt,
				ReadPageSize:     10,
				Source:           filepath.Join("..", "..", "testdata", tc.source),
				URI:              filepath.Join(tempDir, tc.name+".parquet"),
			}

			err := cmd.Run(context.Background())

			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				require.NoError(t, err)

				// Verify output file exists and has correct row count
				reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
				require.NoError(t, err)
				require.Equal(t, int64(3), reader.NumRows())
				_ = reader.PFile.Close()
			}
		})
	}
}

func testCmdFieldEncodingAndCompression(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		DataPageVersion:  1,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	// Test combining field-encoding and field-compression
	wOpt.DataPageVersion = 2
	cmd := Cmd{
		FieldEncoding:    []string{"shoe_brand=DELTA_BYTE_ARRAY"},
		FieldCompression: []string{"shoe_name=ZSTD"},
		ReadOption:       rOpt,
		WriteOption:      wOpt,
		ReadPageSize:     10,
		Source:           filepath.Join("..", "..", "testdata", "good.parquet"),
		URI:              filepath.Join(tempDir, "combined.parquet"),
	}

	err := cmd.Run(context.Background())
	require.NoError(t, err)

	// Verify output file exists and has correct row count
	reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
	require.NoError(t, err)
	require.Equal(t, int64(3), reader.NumRows())
	_ = reader.PFile.Close()
}

func testCmdPreservesEncodingsOverride(t *testing.T) {
	rOpt := pio.ReadOption{}
	tempDir := t.TempDir()

	testFile := "../../testdata/all-types.parquet"

	// Transcode without specifying field encodings
	transcodedFile := filepath.Join(tempDir, "transcoded-preserved.parquet")
	cmd := Cmd{
		ReadOption: rOpt,
		WriteOption: pio.WriteOption{
			CompressionCodec: "ZSTD",
			DataPageVersion:  1,
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		},
		ReadPageSize: 10,
		Source:       testFile,
		URI:          transcodedFile,
	}
	err := cmd.Run(context.Background())
	require.NoError(t, err)

	// Encodings should be preserved (compare with encoding but not compression)
	require.True(t, testutils.HasSameSchema(testFile, transcodedFile,
		pschema.CompareOption{CompareEncoding: true}),
		"Encodings should be preserved when transcoding without field-encoding overrides")

	// Verify data integrity
	catOriginal := cat.Cmd{
		ReadOption:   rOpt,
		ReadPageSize: 1000,
		SampleRatio:  1.0,
		Format:       "json",
		GeoFormat:    "geojson",
		URI:          testFile,
	}
	catTranscoded := cat.Cmd{
		ReadOption:   rOpt,
		ReadPageSize: 1000,
		SampleRatio:  1.0,
		Format:       "json",
		GeoFormat:    "geojson",
		URI:          transcodedFile,
	}

	originalOutput, _ := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, catOriginal.Run(context.Background()))
	})
	transcodedOutput, _ := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, catTranscoded.Run(context.Background()))
	})

	require.Equal(t, originalOutput, transcodedOutput)
}

func testCmdOverridesEncodingWhenSpecified(t *testing.T) {
	rOpt := pio.ReadOption{}
	tempDir := t.TempDir()

	byteArrayTag := "name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=DELTA_BYTE_ARRAY"
	fixedLenTag := "name=Uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID, encoding=DELTA_BYTE_ARRAY"
	testCases := []struct {
		name            string
		source          string
		column          string
		fieldEncoding   string
		schemaTag       string
		dataPageVersion int32
	}{
		{"byte-array-v1", "good.parquet", "shoe_name", "shoe_name=DELTA_BYTE_ARRAY", byteArrayTag, 1},
		{"byte-array-v2", "good.parquet", "shoe_name", "shoe_name=DELTA_BYTE_ARRAY", byteArrayTag, 2},
		{"fixed-len-byte-array-v1", "all-types.parquet", "Uuid", "Uuid=DELTA_BYTE_ARRAY", fixedLenTag, 1},
		{"fixed-len-byte-array-v2", "all-types.parquet", "Uuid", "Uuid=DELTA_BYTE_ARRAY", fixedLenTag, 2},
	}

	dataPageEncodings := func(t *testing.T, uri, column string) []format.Encoding {
		pr, err := pio.NewParquetFileReader(context.Background(), uri, rOpt)
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.PFile.Close()) }()

		colIndex := slices.IndexFunc(pr.Footer.RowGroups[0].Columns, func(col *format.ColumnChunk) bool {
			return strings.EqualFold(strings.Join(col.MetaData.PathInSchema, "."), column)
		})
		require.GreaterOrEqual(t, colIndex, 0, "column [%s] not found", column)

		headers, err := pr.GetAllPageHeaders(context.Background(), 0, int32(colIndex))
		require.NoError(t, err)
		var encodings []format.Encoding
		for _, h := range headers {
			if h.PageType == format.PageType_DATA_PAGE || h.PageType == format.PageType_DATA_PAGE_V2 {
				encodings = append(encodings, h.Encoding)
			}
		}
		require.NotEmpty(t, encodings)
		return encodings
	}

	catOutput := func(t *testing.T, uri string) string {
		catCmd := cat.Cmd{
			ReadOption:   rOpt,
			ReadPageSize: 1000,
			SampleRatio:  1.0,
			Format:       "json",
			GeoFormat:    "geojson",
			URI:          uri,
		}
		output, _ := testutils.CaptureStdoutStderr(func() {
			require.NoError(t, catCmd.Run(context.Background()))
		})
		return output
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			source := filepath.Join("..", "..", "testdata", tc.source)
			transcodedFile := filepath.Join(tempDir, tc.name+".parquet")
			cmd := Cmd{
				FieldEncoding: []string{tc.fieldEncoding},
				ReadOption:    rOpt,
				WriteOption: pio.WriteOption{
					CompressionCodec: "ZSTD",
					DataPageVersion:  tc.dataPageVersion,
					PageSize:         1024 * 1024,
					RowGroupSize:     128 * 1024 * 1024,
				},
				ReadPageSize: 10,
				Source:       source,
				URI:          transcodedFile,
			}
			require.NoError(t, cmd.Run(context.Background()))

			schemaCmd := schema.Cmd{
				Format:     "go",
				ReadOption: rOpt,
				URI:        transcodedFile,
			}
			transcodedSchema, _ := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, schemaCmd.Run(context.Background()))
			})
			require.Contains(t, transcodedSchema, tc.schemaTag)
			for _, encoding := range dataPageEncodings(t, transcodedFile, tc.column) {
				require.Equal(t, format.Encoding_DELTA_BYTE_ARRAY, encoding)
			}

			require.Equal(t, catOutput(t, source), catOutput(t, transcodedFile))
		})
	}
}

func testCmdPreservesEncodingsWithCompressionChange(t *testing.T) {
	rOpt := pio.ReadOption{}
	tempDir := t.TempDir()

	testFile := "../../testdata/all-types.parquet"

	// Transcode with different compression but preserve encodings
	transcodedFile := filepath.Join(tempDir, "transcoded-gzip.parquet")
	cmd := Cmd{
		ReadOption: rOpt,
		WriteOption: pio.WriteOption{
			CompressionCodec: "GZIP",
			DataPageVersion:  1,
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		},
		ReadPageSize: 10,
		Source:       testFile,
		URI:          transcodedFile,
	}
	err := cmd.Run(context.Background())
	require.NoError(t, err)

	// Encodings should be preserved even with different compression
	require.True(t, testutils.HasSameSchema(testFile, transcodedFile,
		pschema.CompareOption{CompareEncoding: true}))
}

func testCmdPreservesEncodingsWithDataPageVersionChange(t *testing.T) {
	rOpt := pio.ReadOption{}
	tempDir := t.TempDir()

	// Transcode from v1 to v2 and preserve encodings (except PLAIN_DICTIONARY)
	transcodedFile := filepath.Join(tempDir, "transcoded-v2.parquet")
	cmd := Cmd{
		ReadOption: rOpt,
		WriteOption: pio.WriteOption{
			CompressionCodec: "SNAPPY",
			DataPageVersion:  2,
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		},
		ReadPageSize: 10,
		Source:       "../../testdata/all-types.parquet",
		URI:          transcodedFile,
	}
	err := cmd.Run(context.Background())
	require.NoError(t, err)

	// Verify file was created and data is correct
	reader, err := pio.NewParquetFileReader(context.Background(), transcodedFile, rOpt)
	require.NoError(t, err)
	require.Equal(t, int64(5), reader.NumRows())
	_ = reader.PFile.Close()

	// Note: PLAIN_DICTIONARY should NOT be in v2 files
	schemaCmd := schema.Cmd{
		Format:     "go",
		ReadOption: rOpt,
		URI:        transcodedFile,
	}
	transcodedSchema, _ := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, schemaCmd.Run(context.Background()))
	})

	// Should not contain PLAIN_DICTIONARY in v2
	require.NotContains(t, transcodedSchema, "PLAIN_DICTIONARY")
}

func TestCmdIsEncodingCompatible(t *testing.T) {
	testCases := []struct {
		encoding string
		dataType string
		expected bool
	}{
		// PLAIN works with all types
		{"PLAIN", "INT32", true},
		{"PLAIN", "INT64", true},
		{"PLAIN", "BYTE_ARRAY", true},
		{"PLAIN", "BOOLEAN", true},
		{"PLAIN", "FLOAT", true},
		{"PLAIN", "DOUBLE", true},

		// Empty type (struct/group) should not accept encoding
		{"PLAIN", "", false},
		{"RLE", "", false},

		// Integer type encodings
		{"RLE", "INT32", false},
		{"RLE", "INT64", false},
		{"BIT_PACKED", "INT32", false},
		{"BIT_PACKED", "INT64", false},
		{"DELTA_BINARY_PACKED", "INT32", true},
		{"DELTA_BINARY_PACKED", "INT64", true},
		{"RLE_DICTIONARY", "INT32", true},
		{"RLE_DICTIONARY", "INT64", true},

		// Integer encodings should not work with other types
		{"DELTA_BINARY_PACKED", "BYTE_ARRAY", false},
		{"DELTA_BINARY_PACKED", "FLOAT", false},
		{"BIT_PACKED", "BYTE_ARRAY", false},
		{"BIT_PACKED", "FLOAT", false},

		// Byte array type encodings
		// Per parquet-go: RLE is NOT supported for BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY
		{"RLE", "BYTE_ARRAY", false},
		{"RLE", "FIXED_LEN_BYTE_ARRAY", false},
		{"DELTA_LENGTH_BYTE_ARRAY", "BYTE_ARRAY", true},
		{"DELTA_LENGTH_BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY", false},
		{"DELTA_BYTE_ARRAY", "BYTE_ARRAY", true},
		{"DELTA_BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY", true},
		{"RLE_DICTIONARY", "BYTE_ARRAY", true},

		// Byte array encodings should not work with other types
		{"DELTA_LENGTH_BYTE_ARRAY", "INT32", false},
		{"DELTA_BYTE_ARRAY", "FLOAT", false},

		// Boolean encodings
		{"RLE", "BOOLEAN", true},
		{"BIT_PACKED", "BOOLEAN", false},

		// Float/Double encodings
		{"RLE_DICTIONARY", "FLOAT", true},
		{"RLE_DICTIONARY", "DOUBLE", true},
		{"BYTE_STREAM_SPLIT", "FLOAT", true},
		{"BYTE_STREAM_SPLIT", "DOUBLE", true},

		// Per parquet-go: BYTE_STREAM_SPLIT supports FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY
		{"BYTE_STREAM_SPLIT", "INT32", true},
		{"BYTE_STREAM_SPLIT", "INT64", true},
		{"BYTE_STREAM_SPLIT", "FIXED_LEN_BYTE_ARRAY", true},
		{"BYTE_STREAM_SPLIT", "BYTE_ARRAY", false},
		{"BYTE_STREAM_SPLIT", "BOOLEAN", false},

		// PLAIN_DICTIONARY (v1 only, but compatibility check doesn't validate page version)
		{"PLAIN_DICTIONARY", "INT32", true},
		{"PLAIN_DICTIONARY", "INT64", true},
		{"PLAIN_DICTIONARY", "BYTE_ARRAY", true},
		{"PLAIN_DICTIONARY", "BOOLEAN", true},
		{"PLAIN_DICTIONARY", "FLOAT", true},
		{"PLAIN_DICTIONARY", "DOUBLE", true},
		{"PLAIN_DICTIONARY", "FIXED_LEN_BYTE_ARRAY", true},

		// Case insensitivity
		{"plain", "int32", true},
		{"PlAiN", "InT32", true},
		{"rle", "boolean", true},

		// Unknown encodings
		{"UNKNOWN_ENCODING", "INT32", false},
		{"INVALID", "BYTE_ARRAY", false},

		// Unknown data types
		{"RLE", "INT96", false},
		{"PLAIN", "UNKNOWN_TYPE", true}, // PLAIN works with all types
	}

	for _, tc := range testCases {
		t.Run(tc.encoding+"-"+tc.dataType, func(t *testing.T) {
			result := pschema.IsEncodingCompatible(tc.encoding, tc.dataType)
			require.Equal(t, tc.expected, result, "encoding=%s, type=%s", tc.encoding, tc.dataType)
		})
	}
}

func TestCmdParseFieldEncodings(t *testing.T) {
	testCases := []struct {
		name            string
		fieldDelimiter  string
		dataPageVersion int32
		fieldEncoding   []string
		expected        map[string]string
		errMsg          string
	}{
		{
			name:            "empty input",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{},
			expected:        map[string]string{},
		},
		{
			name:            "single field encoding with = delimiter",
			fieldDelimiter:  "=",
			dataPageVersion: 1,
			fieldEncoding:   []string{"shoe_brand=PLAIN"},
			expected:        map[string]string{"shoe_brand": "PLAIN"},
		},
		{
			name:            "multiple field encodings with \\a delimiter",
			fieldDelimiter:  "\a",
			dataPageVersion: 1,
			fieldEncoding:   []string{"shoe_brand=PLAIN", "shoe_name=PLAIN"},
			expected:        map[string]string{"shoe_brand": "PLAIN", "shoe_name": "PLAIN"},
		},
		{
			name:            "nested field path with tab delimiter",
			fieldDelimiter:  "\t",
			dataPageVersion: 1,
			fieldEncoding:   []string{"parent\tchild\tleaf=RLE"},
			expected:        map[string]string{"parent\x01child\x01leaf": "RLE"},
		},
		{
			name:            "case insensitive encoding with . delimiter",
			fieldDelimiter:  ".",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field=plain"},
			expected:        map[string]string{"field": "PLAIN"},
		},
		{
			name:            "encoding with whitespace and | delimiter",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"  field  =  RLE  "},
			expected:        map[string]string{"field": "RLE"},
		},
		{
			name:            "multi-char delimiter 12",
			fieldDelimiter:  "12",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field=PLAIN"},
			expected:        map[string]string{"field": "PLAIN"},
		},
		{
			name:            "empty delimiter defaults to dot",
			fieldDelimiter:  "",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field=PLAIN"},
			expected:        map[string]string{"field": "PLAIN"},
		},
		{
			name:            "missing equals sign",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"fieldPLAIN"},
			errMsg:          "invalid field encoding format",
		},
		{
			name:            "empty field path",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"=PLAIN"},
			errMsg:          "empty field path",
		},
		{
			name:            "empty encoding",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field="},
			errMsg:          "empty encoding",
		},
		{
			name:            "invalid encoding",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field=INVALID_ENCODING"},
			errMsg:          "invalid encoding",
		},
		{
			name:            "plain_dictionary allowed in v1",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field=PLAIN_DICTIONARY"},
			expected:        map[string]string{"field": "PLAIN_DICTIONARY"},
		},
		{
			name:            "plain_dictionary not allowed in v2",
			fieldDelimiter:  "|",
			dataPageVersion: 2,
			fieldEncoding:   []string{"field=PLAIN_DICTIONARY"},
			errMsg:          "PLAIN_DICTIONARY encoding is only allowed with data page version 1",
		},
		{
			name:            "delta_byte_array allowed in v1",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field=DELTA_BYTE_ARRAY"},
			expected:        map[string]string{"field": "DELTA_BYTE_ARRAY"},
		},
		{
			name:            "delta_binary_packed not allowed in v1",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field=DELTA_BINARY_PACKED"},
			errMsg:          "[DELTA_BINARY_PACKED] encoding is only allowed with data page version 2",
		},
		{
			name:            "delta_length_byte_array not allowed in v1",
			fieldDelimiter:  "|",
			dataPageVersion: 1,
			fieldEncoding:   []string{"field=DELTA_LENGTH_BYTE_ARRAY"},
			errMsg:          "[DELTA_LENGTH_BYTE_ARRAY] encoding is only allowed with data page version 2",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := Cmd{
				FieldDelimiter: tc.fieldDelimiter,
				FieldEncoding:  tc.fieldEncoding,
				ReadOption:     pio.ReadOption{},
				WriteOption: pio.WriteOption{
					CompressionCodec: "SNAPPY",
					DataPageVersion:  tc.dataPageVersion,
					PageSize:         1024 * 1024,
					RowGroupSize:     128 * 1024 * 1024,
				},
			}
			result, err := cmd.parseFieldEncodings()

			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.expected, result)
			}
		})
	}
}

func TestCmd_getAllowedEncodings(t *testing.T) {
	testCases := []struct {
		name              string
		dataType          string
		expectedEncodings []string
	}{
		{
			name:     "BOOLEAN",
			dataType: "BOOLEAN",
			expectedEncodings: []string{
				"PLAIN", "PLAIN_DICTIONARY", "RLE", "RLE_DICTIONARY",
			},
		},
		{
			name:     "BYTE_ARRAY",
			dataType: "BYTE_ARRAY",
			expectedEncodings: []string{
				"PLAIN", "DELTA_BYTE_ARRAY", "DELTA_LENGTH_BYTE_ARRAY", "PLAIN_DICTIONARY", "RLE_DICTIONARY",
			},
		},
		{
			name:     "INT32",
			dataType: "INT32",
			expectedEncodings: []string{
				"PLAIN", "BYTE_STREAM_SPLIT", "DELTA_BINARY_PACKED", "PLAIN_DICTIONARY", "RLE_DICTIONARY",
			},
		},
		{
			name:     "INT64",
			dataType: "INT64",
			expectedEncodings: []string{
				"PLAIN", "BYTE_STREAM_SPLIT", "DELTA_BINARY_PACKED", "PLAIN_DICTIONARY", "RLE_DICTIONARY",
			},
		},
		{
			name:     "FLOAT",
			dataType: "FLOAT",
			expectedEncodings: []string{
				"PLAIN", "BYTE_STREAM_SPLIT", "PLAIN_DICTIONARY", "RLE_DICTIONARY",
			},
		},
		{
			name:     "DOUBLE",
			dataType: "DOUBLE",
			expectedEncodings: []string{
				"PLAIN", "BYTE_STREAM_SPLIT", "PLAIN_DICTIONARY", "RLE_DICTIONARY",
			},
		},
		{
			name:     "FIXED_LEN_BYTE_ARRAY",
			dataType: "FIXED_LEN_BYTE_ARRAY",
			expectedEncodings: []string{
				"PLAIN", "BYTE_STREAM_SPLIT", "DELTA_BYTE_ARRAY", "PLAIN_DICTIONARY", "RLE_DICTIONARY",
			},
		},
		{
			name:     "unknown type",
			dataType: "UNKNOWN_TYPE",
			expectedEncodings: []string{
				"PLAIN",
			},
		},
		{
			name:     "lowercase input",
			dataType: "byte_array",
			expectedEncodings: []string{
				"PLAIN", "DELTA_BYTE_ARRAY", "DELTA_LENGTH_BYTE_ARRAY", "PLAIN_DICTIONARY", "RLE_DICTIONARY",
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := pschema.GetAllowedEncodings(tc.dataType)
			require.Equal(t, tc.expectedEncodings, result)
		})
	}
}

func TestCmdParseFieldBloomFilters(t *testing.T) {
	testCases := []struct {
		name             string
		fieldDelimiter   string
		fieldBloomFilter []string
		expected         map[string]string
		errMsg           string
	}{
		{
			name:             "empty input",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{},
			expected:         map[string]string{},
		},
		{
			name:             "enable bloom filter with = delimiter",
			fieldDelimiter:   "=",
			fieldBloomFilter: []string{"ID=true"},
			expected:         map[string]string{"ID": "true"},
		},
		{
			name:             "disable bloom filter with \\a delimiter",
			fieldDelimiter:   "\a",
			fieldBloomFilter: []string{"ID=false"},
			expected:         map[string]string{"ID": "false"},
		},
		{
			name:             "enable with size and tab delimiter",
			fieldDelimiter:   "\t",
			fieldBloomFilter: []string{"ID=2048"},
			expected:         map[string]string{"ID": "2048"},
		},
		{
			name:             "multiple fields with . delimiter",
			fieldDelimiter:   ".",
			fieldBloomFilter: []string{"ID=true", "Name=4096", "Age=false"},
			expected:         map[string]string{"ID": "true", "Name": "4096", "Age": "false"},
		},
		{
			name:             "nested field with | delimiter",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"parent|child=true"},
			expected:         map[string]string{"parent\x01child": "true"},
		},
		{
			name:             "multi-char delimiter 12",
			fieldDelimiter:   "12",
			fieldBloomFilter: []string{"ID=true"},
			expected:         map[string]string{"ID": "true"},
		},
		{
			name:             "empty delimiter defaults to dot",
			fieldDelimiter:   "",
			fieldBloomFilter: []string{"ID=true"},
			expected:         map[string]string{"ID": "true"},
		},
		{
			name:             "missing equals sign",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"IDtrue"},
			errMsg:           "invalid field bloom filter format",
		},
		{
			name:             "empty field path",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"=true"},
			errMsg:           "empty field path",
		},
		{
			name:             "empty value",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"ID="},
			errMsg:           "empty value",
		},
		{
			name:             "invalid value",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"ID=maybe"},
			errMsg:           "invalid bloom filter size [maybe] for field [ID]: not a number",
		},
		{
			name:             "not power of 2",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"ID=3000"},
			errMsg:           "must be a power of 2",
		},
		{
			name:             "zero size",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"ID=0"},
			errMsg:           "invalid bloom filter value",
		},
		{
			name:             "negative size",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"ID=-1"},
			errMsg:           "invalid bloom filter value",
		},
		{
			name:             "below minimum size",
			fieldDelimiter:   "|",
			fieldBloomFilter: []string{"ID=16"},
			errMsg:           "invalid bloom filter value",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := Cmd{
				FieldDelimiter:   tc.fieldDelimiter,
				FieldBloomFilter: tc.fieldBloomFilter,
				ReadOption:       pio.ReadOption{},
			}
			result, err := cmd.parseFieldBloomFilters()

			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.expected, result)
			}
		})
	}
}

func testCmdFieldBloomFilter(t *testing.T) {
	rOpt := pio.ReadOption{}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		DataPageVersion:  1,
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	t.Run("add bloom filter", func(t *testing.T) {
		cmd := Cmd{
			FieldBloomFilter: []string{"shoe_brand=true"},
			ReadOption:       rOpt,
			WriteOption:      wOpt,
			ReadPageSize:     10,
			Source:           filepath.Join("..", "..", "testdata", "good.parquet"),
			URI:              filepath.Join(tempDir, "add-bloom.parquet"),
		}
		err := cmd.Run(context.Background())
		require.NoError(t, err)

		// Verify bloom filter was added
		reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
		require.NoError(t, err)
		defer func() { _ = reader.PFile.Close() }()
		require.Equal(t, int64(3), reader.NumRows())

		// Check that bloom filter offset is set for the first column
		col := reader.Footer.RowGroups[0].Columns[0]
		require.True(t, col.MetaData.IsSetBloomFilterOffset())
	})

	t.Run("remove bloom filter", func(t *testing.T) {
		cmd := Cmd{
			FieldBloomFilter: []string{"ID=false"},
			ReadOption:       rOpt,
			WriteOption:      wOpt,
			ReadPageSize:     10,
			Source:           filepath.Join("..", "..", "testdata", "bloom-filter.parquet"),
			URI:              filepath.Join(tempDir, "remove-bloom.parquet"),
		}
		err := cmd.Run(context.Background())
		require.NoError(t, err)

		// Verify bloom filter was removed for ID but preserved for Name and Score
		reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
		require.NoError(t, err)
		defer func() { _ = reader.PFile.Close() }()
		require.Equal(t, int64(10), reader.NumRows())

		// ID should not have bloom filter
		col := reader.Footer.RowGroups[0].Columns[0]
		require.False(t, col.MetaData.IsSetBloomFilterOffset(), "ID should not have bloom filter")

		// Name should still have bloom filter
		col = reader.Footer.RowGroups[0].Columns[1]
		require.True(t, col.MetaData.IsSetBloomFilterOffset(), "Name should still have bloom filter")
	})

	t.Run("add bloom filter with custom size", func(t *testing.T) {
		cmd := Cmd{
			FieldBloomFilter: []string{"shoe_brand=2048"},
			ReadOption:       rOpt,
			WriteOption:      wOpt,
			ReadPageSize:     10,
			Source:           filepath.Join("..", "..", "testdata", "good.parquet"),
			URI:              filepath.Join(tempDir, "add-bloom-size.parquet"),
		}
		err := cmd.Run(context.Background())
		require.NoError(t, err)

		reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
		require.NoError(t, err)
		defer func() { _ = reader.PFile.Close() }()

		col := reader.Footer.RowGroups[0].Columns[0]
		require.True(t, col.MetaData.IsSetBloomFilterOffset())
	})

	t.Run("preserve bloom filter by default", func(t *testing.T) {
		cmd := Cmd{
			ReadOption:   rOpt,
			WriteOption:  wOpt,
			ReadPageSize: 10,
			Source:       filepath.Join("..", "..", "testdata", "bloom-filter.parquet"),
			URI:          filepath.Join(tempDir, "preserve-bloom.parquet"),
		}
		err := cmd.Run(context.Background())
		require.NoError(t, err)

		reader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
		require.NoError(t, err)
		defer func() { _ = reader.PFile.Close() }()

		// ID should still have bloom filter (preserved from source)
		col := reader.Footer.RowGroups[0].Columns[0]
		require.True(t, col.MetaData.IsSetBloomFilterOffset(), "ID bloom filter should be preserved")

		// Age should not have bloom filter (was not in source)
		col = reader.Footer.RowGroups[0].Columns[2]
		require.False(t, col.MetaData.IsSetBloomFilterOffset(), "Age should not have bloom filter")
	})
}

func TestCmdParseFieldCompressions(t *testing.T) {
	testCases := []struct {
		name             string
		fieldDelimiter   string
		fieldCompression []string
		expected         map[string]string
		errMsg           string
	}{
		{
			name:             "empty input",
			fieldDelimiter:   "|",
			fieldCompression: []string{},
			expected:         map[string]string{},
		},
		{
			name:             "single field compression with \\a delimiter",
			fieldDelimiter:   "\a",
			fieldCompression: []string{"shoe_brand=SNAPPY"},
			expected:         map[string]string{"shoe_brand": "SNAPPY"},
		},
		{
			name:             "multiple field compressions with = delimiter",
			fieldDelimiter:   "=",
			fieldCompression: []string{"shoe_brand=SNAPPY", "shoe_name=ZSTD"},
			expected:         map[string]string{"shoe_brand": "SNAPPY", "shoe_name": "ZSTD"},
		},
		{
			name:             "nested field path with | delimiter",
			fieldDelimiter:   "|",
			fieldCompression: []string{"parent|child|leaf=GZIP"},
			expected:         map[string]string{"parent\x01child\x01leaf": "GZIP"},
		},
		{
			name:             "case insensitive codec with . delimiter",
			fieldDelimiter:   ".",
			fieldCompression: []string{"field=snappy"},
			expected:         map[string]string{"field": "SNAPPY"},
		},
		{
			name:             "codec with whitespace and tab delimiter",
			fieldDelimiter:   "\t",
			fieldCompression: []string{"  field  =  ZSTD  "},
			expected:         map[string]string{"field": "ZSTD"},
		},
		{
			name:             "all valid codecs with | delimiter",
			fieldDelimiter:   "|",
			fieldCompression: []string{"f1=UNCOMPRESSED", "f2=SNAPPY", "f3=GZIP", "f4=LZ4", "f5=LZ4_RAW", "f6=ZSTD", "f7=BROTLI"},
			expected: map[string]string{
				"f1": "UNCOMPRESSED",
				"f2": "SNAPPY",
				"f3": "GZIP",
				"f4": "LZ4",
				"f5": "LZ4_RAW",
				"f6": "ZSTD",
				"f7": "BROTLI",
			},
		},
		{
			name:             "multi-char delimiter 12",
			fieldDelimiter:   "12",
			fieldCompression: []string{"field=SNAPPY"},
			expected:         map[string]string{"field": "SNAPPY"},
		},
		{
			name:             "empty delimiter defaults to dot",
			fieldDelimiter:   "",
			fieldCompression: []string{"field=SNAPPY"},
			expected:         map[string]string{"field": "SNAPPY"},
		},
		{
			name:             "missing equals sign",
			fieldDelimiter:   "|",
			fieldCompression: []string{"fieldSNAPPY"},
			errMsg:           "invalid field compression format",
		},
		{
			name:             "empty field path",
			fieldDelimiter:   "|",
			fieldCompression: []string{"=SNAPPY"},
			errMsg:           "empty field path",
		},
		{
			name:             "empty compression codec",
			fieldDelimiter:   "|",
			fieldCompression: []string{"field="},
			errMsg:           "empty compression codec",
		},
		{
			name:             "invalid compression codec",
			fieldDelimiter:   "|",
			fieldCompression: []string{"field=INVALID_CODEC"},
			errMsg:           "invalid compression codec",
		},
		{
			name:             "LZO not supported",
			fieldDelimiter:   "|",
			fieldCompression: []string{"field=LZO"},
			errMsg:           "invalid compression codec",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := Cmd{
				FieldDelimiter:   tc.fieldDelimiter,
				FieldCompression: tc.fieldCompression,
				ReadOption:       pio.ReadOption{},
			}
			result, err := cmd.parseFieldCompressions()

			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.expected, result)
			}
		})
	}
}

func TestWriterContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	writerChan := make(chan any)

	err := pio.PipelineWriter(ctx, nil, writerChan, "test-target")
	require.ErrorIs(t, err, context.Canceled)
}

func testCmdDecryptEncrypted(t *testing.T) {
	var (
		footerKey = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
		doubleKey = "MTIzNDU2Nzg5MDEyMzQ1MA=="
		floatKey  = "MTIzNDU2Nzg5MDEyMzQ1MQ=="
		aadPrefix = new("dGVzdGVy")
	)
	encReadOption := pio.ReadOption{
		FooterKey:  footerKey,
		ColumnKeys: []string{"double_field=" + doubleKey, "float_field=" + floatKey},
	}
	wOpt := pio.WriteOption{
		CompressionCodec: "SNAPPY",
		PageSize:         1024 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
	}
	tempDir := t.TempDir()

	testCases := []struct {
		name   string
		source string
		rOpt   pio.ReadOption
		errMsg string
	}{
		{
			name:   "footer",
			source: "../../testdata/encrypted-footer.parquet",
			rOpt:   encReadOption,
		},
		{
			name:   "columns",
			source: "../../testdata/encrypted-columns.parquet",
			rOpt:   encReadOption,
		},
		{
			name:   "aad",
			source: "../../testdata/encrypted-aad.parquet",
			rOpt: pio.ReadOption{
				FooterKey:  footerKey,
				ColumnKeys: []string{"double_field=" + doubleKey, "float_field=" + floatKey},
				AADPrefix:  aadPrefix,
			},
		},
		{
			name:   "uniform",
			source: "../../testdata/uniform-encryption.parquet",
			rOpt:   pio.ReadOption{FooterKey: footerKey},
		},
		{
			name:   "no-key",
			source: "../../testdata/encrypted-footer.parquet",
			rOpt:   pio.ReadOption{},
			errMsg: "failed to read from",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := Cmd{
				ReadOption:   tc.rOpt,
				WriteOption:  wOpt,
				ReadPageSize: 10,
				Source:       tc.source,
				URI:          filepath.Join(tempDir, tc.name+".parquet"),
			}
			err := cmd.Run(context.Background())
			if tc.errMsg != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
				return
			}
			require.NoError(t, err)

			plainReader, err := pio.NewParquetFileReader(context.Background(), cmd.URI, pio.ReadOption{})
			require.NoError(t, err)
			require.Equal(t, int64(50), plainReader.NumRows())
			_ = plainReader.PFile.Close()
		})
	}
}

func testCmdEncryptWriter(t *testing.T) {
	tempDir := t.TempDir()
	plainSource := filepath.Join("..", "..", "testdata", "good.parquet")
	wantOutput := testutils.CommandStdout(t, transcodeTestCatCmd(plainSource, pio.ReadOption{}))

	encryptedSource := filepath.Join(tempDir, "encrypted-source.parquet")
	require.NoError(t, Cmd{
		ReadOption: pio.ReadOption{},
		WriteOption: pio.WriteOption{
			CompressionCodec: "SNAPPY",
			DataPageVersion:  2,
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
			WriterFooterKey:  transcodeEncryptionFooterKey,
		},
		ReadPageSize: 10,
		Source:       plainSource,
		URI:          encryptedSource,
	}.Run(context.Background()))

	testCases := []struct {
		name        string
		source      string
		readOption  pio.ReadOption
		writeOption pio.WriteOption
		outputRead  pio.ReadOption
		footerMagic string
	}{
		{
			name:       "encrypted-footer",
			source:     plainSource,
			readOption: pio.ReadOption{},
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  transcodeEncryptionFooterKey,
			},
			outputRead:  pio.ReadOption{FooterKey: transcodeEncryptionFooterKey},
			footerMagic: "PARE",
		},
		{
			name:       "encrypted-footer-column-keys",
			source:     plainSource,
			readOption: pio.ReadOption{},
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  transcodeEncryptionFooterKey,
				WriterColumnKeys: []string{"shoe_name=" + transcodeEncryptionColumnKey},
			},
			outputRead: pio.ReadOption{
				FooterKey:  transcodeEncryptionFooterKey,
				ColumnKeys: []string{"shoe_name=" + transcodeEncryptionColumnKey},
			},
			footerMagic: "PARE",
		},
		{
			name:       "plaintext-footer-column-keys",
			source:     plainSource,
			readOption: pio.ReadOption{},
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  transcodeEncryptionFooterKey,
				WriterColumnKeys: []string{"shoe_name=" + transcodeEncryptionColumnKey},
				PlaintextFooter:  true,
			},
			outputRead: pio.ReadOption{
				FooterKey:  transcodeEncryptionFooterKey,
				ColumnKeys: []string{"shoe_name=" + transcodeEncryptionColumnKey},
			},
			footerMagic: "PAR1",
		},
		{
			name:       "read-encrypted-write-different-footer",
			source:     encryptedSource,
			readOption: pio.ReadOption{FooterKey: transcodeEncryptionFooterKey},
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  transcodeEncryptionOtherFooterKey,
			},
			outputRead:  pio.ReadOption{FooterKey: transcodeEncryptionOtherFooterKey},
			footerMagic: "PARE",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			uri := filepath.Join(tempDir, tc.name+".parquet")
			cmd := Cmd{
				ReadOption:   tc.readOption,
				WriteOption:  tc.writeOption,
				ReadPageSize: 10,
				Source:       tc.source,
				URI:          uri,
			}
			require.NoError(t, cmd.Run(context.Background()))
			require.Equal(t, tc.footerMagic, testutils.ParquetFooterMagic(t, uri))
			require.Equal(t, wantOutput, testutils.CommandStdout(t, transcodeTestCatCmd(uri, tc.outputRead)))
		})
	}
}

func testCmdEncryptWriterErrors(t *testing.T) {
	tempDir := t.TempDir()

	testCases := []struct {
		name        string
		writeOption pio.WriteOption
		errMsg      string
	}{
		{
			name: "missing-footer-key",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterColumnKeys: []string{"shoe_name=" + transcodeEncryptionColumnKey},
			},
			errMsg: "--writer-footer-key is required",
		},
		{
			name: "bad-base64",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  new("not base64"),
			},
			errMsg: "invalid base64 writer footer key",
		},
		{
			name: "wrong-key-size",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  new("MTIzNDU="),
			},
			errMsg: "writer footer key must be 16, 24, or 32 bytes",
		},
		{
			name: "missing-column-key-path",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  transcodeEncryptionFooterKey,
				WriterColumnKeys: []string{"missing=" + transcodeEncryptionColumnKey},
			},
			errMsg: "writer column key path [missing] not found in schema",
		},
		{
			name: "duplicate-column-key-path",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  transcodeEncryptionFooterKey,
				WriterColumnKeys: []string{
					"shoe_name=" + transcodeEncryptionColumnKey,
					"shoe_name=" + transcodeEncryptionColumnKey,
				},
			},
			errMsg: "duplicate writer column key path [shoe_name]",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := Cmd{
				ReadOption:   pio.ReadOption{},
				WriteOption:  tc.writeOption,
				ReadPageSize: 10,
				Source:       filepath.Join("..", "..", "testdata", "good.parquet"),
				URI:          filepath.Join(tempDir, tc.name+".parquet"),
			}
			err := cmd.Run(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func BenchmarkTranscodeCmd(b *testing.B) {
	savedStdout, savedStderr := os.Stdout, os.Stderr
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0o666)
	if err != nil {
		b.Fatal(err)
	}
	os.Stdout = devNull
	defer func() {
		os.Stdout, os.Stderr = savedStdout, savedStderr
		_ = devNull.Close()
	}()

	tempDir := b.TempDir()
	cmd := Cmd{
		ReadOption: pio.ReadOption{},
		WriteOption: pio.WriteOption{
			CompressionCodec: "ZSTD",
			DataPageVersion:  1,
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		},
		ReadPageSize: 1000,
		Source:       "../../build/benchmark.parquet",
		URI:          filepath.Join(tempDir, "transcoded.parquet"),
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
}

func TestCmdFailureLeavesNoReadableOutput(t *testing.T) {
	uri := filepath.Join(t.TempDir(), "out.parquet")
	cmd := Cmd{
		ReadOption:   pio.ReadOption{MaxPageSize: 10},
		ReadPageSize: 1,
		Source:       "../../testdata/good.parquet",
		URI:          uri,
	}
	require.ErrorContains(t, cmd.Run(context.Background()), "exceeds limit 10")
	require.FileExists(t, uri)
	_, err := pio.NewParquetFileReader(context.Background(), uri, pio.ReadOption{})
	require.Error(t, err, "partial output must not open as Parquet")
}

// cat prints an absent VARIANT and one that encodes null alike, so compare the stored levels and bytes.
func testCmdVerifyVariantNulls(t *testing.T) {
	cmd := Cmd{
		ReadOption:   pio.ReadOption{},
		WriteOption:  pio.WriteOption{CompressionCodec: "ZSTD", DataPageVersion: 1},
		ReadPageSize: 100,
		Source:       "../../testdata/variant-layouts.parquet",
		URI:          filepath.Join(t.TempDir(), "variant-layouts.parquet"),
	}
	require.NoError(t, cmd.Run(context.Background()))
	require.Equal(t, testutils.RawColumns(t, cmd.Source), testutils.RawColumns(t, cmd.URI))
}
