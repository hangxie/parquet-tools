package inspect

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	pio "github.com/hangxie/parquet-tools/io"
	pschema "github.com/hangxie/parquet-tools/schema"
)

var (
	encFooterKey = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
	encDoubleKey = "MTIzNDU2Nzg5MDEyMzQ1MA=="
	encFloatKey  = "MTIzNDU2Nzg5MDEyMzQ1MQ=="
	encAADPrefix = new("dGVzdGVy")
	encWrongKey  = "d3Jvbmd3cm9uZ3dyb25nMQ=="
)

func TestInspect(t *testing.T) {
	const badIndex = "../../testdata/page-index-past-eof.parquet"
	info, err := os.Stat(badIndex)
	require.NoError(t, err)
	reader, err := parquet.OpenColumnFile(t.Context(), badIndex)
	require.NoError(t, err)
	indexOffset := reader.Footer().RowGroups[0].Columns[0].GetColumnIndexOffset()
	require.NoError(t, reader.Close())
	rOpt := pio.ReadOption{}
	testCases := map[string]struct {
		cmd    Cmd
		golden string
		errMsg string
	}{
		// file level
		"file/good": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet"},
			golden: "inspect-good-file.json",
		},
		"file/encrypted-no-key": {
			cmd:    Cmd{ReadOption: rOpt, URI: "encrypted-footer.parquet"},
			errMsg: "decryption key required for footer",
		},
		"file/encrypted-wrong-key": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: &encWrongKey}, URI: "encrypted-footer.parquet"},
			errMsg: "decrypt",
		},
		"file/encrypted-columns": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey, ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey}}, URI: "encrypted-columns.parquet"},
			golden: "inspect-enc-columns-file.json",
		},
		"file/encrypted-columns-no-keys": {
			cmd:    Cmd{ReadOption: rOpt, URI: "encrypted-columns.parquet"},
			golden: "inspect-enc-columns-file.json",
		},
		"file/encrypted-footer": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey, ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey}}, URI: "encrypted-footer.parquet"},
			golden: "inspect-enc-footer-file.json",
		},
		"file/encrypted-uniform": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey}, URI: "uniform-encryption.parquet"},
			golden: "inspect-enc-uniform-file.json",
		},
		"file/dict-page": {
			cmd:    Cmd{ReadOption: rOpt, URI: "dict-page.parquet"},
			golden: "inspect-dict-page-file.json",
		},
		"file/row-group": {
			cmd:    Cmd{ReadOption: rOpt, URI: "row-group.parquet"},
			golden: "inspect-row-group-file.json",
		},
		// The column's physical type is -7, which the format does not define.
		"file/unknown-physical-type": {
			cmd:    Cmd{ReadOption: rOpt, URI: "PARQUET-1481.parquet"},
			golden: "inspect-parquet-1481-file.json",
		},
		"column-chunk/unknown-physical-type": {
			cmd:    Cmd{ReadOption: rOpt, URI: "PARQUET-1481.parquet", RowGroup: new(0), ColumnChunk: new(0)},
			golden: "inspect-parquet-1481-rg0-cc0.json",
		},
		"file/non-existent": {
			cmd:    Cmd{ReadOption: rOpt, URI: "nonexistent.parquet"},
			errMsg: "no such file or directory",
		},
		// row group level
		"row-group/good-rg-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0)},
			golden: "inspect-good-rg0.json",
		},
		"row-group/encrypted-columns-rg0": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey, ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey}}, URI: "encrypted-columns.parquet", RowGroup: new(0)},
			golden: "inspect-enc-columns-rg0.json",
		},
		"row-group/encrypted-columns-no-keys-rg0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "encrypted-columns.parquet", RowGroup: new(0)},
			golden: "inspect-enc-columns-no-keys-rg0.json",
		},
		"row-group/encrypted-uniform-rg0": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey}, URI: "uniform-encryption.parquet", RowGroup: new(0)},
			golden: "inspect-enc-uniform-rg0.json",
		},
		"row-group/row-group-rg-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "row-group.parquet", RowGroup: new(0)},
			golden: "inspect-row-group-rg0.json",
		},
		"row-group/row-group-rg-1": {
			cmd:    Cmd{ReadOption: rOpt, URI: "row-group.parquet", RowGroup: new(1)},
			golden: "inspect-row-group-rg1.json",
		},
		"row-group/negative-index": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(-1)},
			errMsg: "row group index -1 out of range",
		},
		"row-group/out-of-range": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(999)},
			errMsg: "row group index 999 out of range",
		},
		"row-group/geospatial": {
			cmd:    Cmd{ReadOption: rOpt, URI: "geospatial.parquet", RowGroup: new(0)},
			golden: "inspect-geospatial-rg0.json",
		},
		"row-group/nil-statistics": {
			cmd:    Cmd{ReadOption: rOpt, URI: "nil-statistics.parquet", RowGroup: new(0)},
			golden: "inspect-nil-statistics-rg0.json",
		},
		"row-group/all-types": {
			cmd:    Cmd{ReadOption: rOpt, URI: "all-types.parquet", RowGroup: new(0)},
			golden: "inspect-all-types-rg0.json",
		},
		"row-group/unknown-type": {
			cmd:    Cmd{ReadOption: rOpt, URI: "unknown-type.parquet", RowGroup: new(0)},
			golden: "inspect-unknown-type-rg0.json",
		},
		"row-group/bloom-filter": {
			cmd:    Cmd{ReadOption: rOpt, URI: "bloom-filter.parquet", RowGroup: new(0)},
			golden: "inspect-bloom-filter-rg0.json",
		},
		// Non-finite values reach JSON through column statistics as well.
		"row-group/non-finite": {
			cmd:    Cmd{ReadOption: rOpt, URI: "non-finite.parquet", RowGroup: new(0)},
			golden: "inspect-non-finite-rg0.json",
		},
		// column chunk level
		"column-chunk/good-col-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0)},
			golden: "inspect-good-rg0-cc0.json",
		},
		// Listing page headers skips page bodies, so it needs no raised limit.
		"column-chunk/large-decompressed-page": {
			cmd:    Cmd{ReadOption: rOpt, URI: "large-decompressed-page.parquet", RowGroup: new(0), ColumnChunk: new(0)},
			golden: "inspect-large-decompressed-page-rg0-cc0.json",
		},
		"column-chunk/encrypted-columns-float": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey, ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey}}, URI: "encrypted-columns.parquet", RowGroup: new(0), ColumnChunk: new(4)},
			golden: "inspect-enc-columns-rg0-cc4.json",
		},
		"column-chunk/encrypted-uniform-boolean": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey}, URI: "uniform-encryption.parquet", RowGroup: new(0), ColumnChunk: new(0)},
			golden: "inspect-enc-uniform-rg0-cc0.json",
		},
		"column-chunk/encrypted-columns-no-key": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey}, URI: "encrypted-columns.parquet", RowGroup: new(0), ColumnChunk: new(4)},
			errMsg: "decryption key required for column float_field",
		},
		"column-chunk/dict-page-col-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0)},
			golden: "inspect-dict-page-rg0-cc0.json",
		},
		"column-chunk/all-types-interval": {
			cmd:    Cmd{ReadOption: rOpt, URI: "all-types.parquet", RowGroup: new(0), ColumnChunk: new(39)},
			golden: "inspect-all-types-rg0-cc39.json",
		},
		"column-chunk/unknown-type-col-1": {
			cmd:    Cmd{ReadOption: rOpt, URI: "unknown-type.parquet", RowGroup: new(0), ColumnChunk: new(1)},
			golden: "inspect-unknown-type-rg0-cc1.json",
		},
		"column-chunk/bloom-filter-col-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "bloom-filter.parquet", RowGroup: new(0), ColumnChunk: new(0)},
			golden: "inspect-bloom-filter-rg0-cc0.json",
		},
		"column-chunk/repeated-row-group-rg1-col-1": {
			cmd:    Cmd{ReadOption: rOpt, URI: "repeated-row-group.parquet", RowGroup: new(1), ColumnChunk: new(1)},
			golden: "inspect-repeated-row-group-rg1-cc1.json",
		},
		"column-chunk/non-finite-float16": {
			cmd:    Cmd{ReadOption: rOpt, URI: "non-finite.parquet", RowGroup: new(0), ColumnChunk: new(3)},
			golden: "inspect-non-finite-rg0-cc3.json",
		},
		"column-chunk/negative-column-index": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(-1)},
			errMsg: "column chunk index -1 out of range",
		},
		"column-chunk/out-of-range-column": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(999)},
			errMsg: "column chunk index 999 out of range",
		},
		"column-chunk/without-row-group": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", ColumnChunk: new(0)},
			errMsg: "--column-chunk requires --row-group",
		},
		"column-chunk/negative-row-group": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(-1), ColumnChunk: new(0)},
			errMsg: "row group index -1 out of range",
		},
		"column-chunk/out-of-range-row-group": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(999), ColumnChunk: new(0)},
			errMsg: "row group index 999 out of range",
		},
		"column-chunk/page-index-past-eof": {
			cmd:    Cmd{ReadOption: rOpt, URI: "page-index-past-eof.parquet", RowGroup: new(0), ColumnChunk: new(0)},
			errMsg: fmt.Sprintf("index at offset %d with length 1073741824 exceeds file size %d", indexOffset, info.Size()),
		},
		// page level
		"page/good-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-good-rg0-cc0-pg0.json",
		},
		"page/dict-page-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-dict-page-rg0-cc0-pg0.json",
		},
		"page/dict-page-page-1": {
			cmd:    Cmd{ReadOption: rOpt, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(1)},
			golden: "inspect-dict-page-rg0-cc0-pg1.json",
		},
		"page/row-group-rg1-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "row-group.parquet", RowGroup: new(1), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-row-group-rg1-cc0-pg0.json",
		},
		// The second row group's chunks store a bad path, which must not decide whose values the page shows.
		"page/corrupt-column-path-rg1-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "corrupt-column-path.parquet", RowGroup: new(1), ColumnChunk: new(1), Page: new(0)},
			golden: "inspect-column-paths-rg1-cc1-pg0.json",
		},
		"page/swapped-column-paths-rg1-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "swapped-column-paths.parquet", RowGroup: new(1), ColumnChunk: new(1), Page: new(0)},
			golden: "inspect-column-paths-rg1-cc1-pg0.json",
		},
		"page/data-page-v2-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "data-page-v2.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-data-page-v2-rg0-cc0-pg0.json",
		},
		"page/ultra-wide-last-column": {
			cmd:    Cmd{ReadOption: rOpt, URI: "ultra-wide.parquet", RowGroup: new(0), ColumnChunk: new(2047), Page: new(0)},
			golden: "inspect-ultra-wide-rg0-cc2047-pg0.json",
		},
		"page/crc32-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "crc32.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-crc32-rg0-cc0-pg0.json",
		},
		"page/non-finite-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "non-finite.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-non-finite-rg0-cc0-pg0.json",
		},
		// The column is UNKNOWN, and a page shows the values as stored.
		"page/unknown-type-col-1-page-2": {
			cmd:    Cmd{ReadOption: rOpt, URI: "unknown-type.parquet", RowGroup: new(0), ColumnChunk: new(1), Page: new(2)},
			golden: "inspect-unknown-type-rg0-cc1-pg2.json",
		},
		"page/good-page-1": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(1)},
			golden: "inspect-good-rg0-cc0-pg1.json",
		},
		// Each page read honors the limits to the byte: at the page's size it reads, one below it fails.
		"page/good-page-0-max-page-size-at-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: 33}, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-good-rg0-cc0-pg0.json",
		},
		"page/good-page-0-max-page-size-below-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: 32}, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			errMsg: "exceeds limit 32",
		},
		"page/good-page-0-max-decompressed-size-at-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 8}, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-good-rg0-cc0-pg0.json",
		},
		"page/good-page-0-max-decompressed-size-below-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 7}, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			errMsg: "exceeds maximum allowed size 7",
		},
		"page/dict-page-page-0-max-page-size-at-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: 53}, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-dict-page-rg0-cc0-pg0.json",
		},
		"page/dict-page-page-0-max-page-size-below-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: 52}, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			errMsg: "exceeds limit 52",
		},
		"page/dict-page-page-0-max-decompressed-size-at-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 28}, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-dict-page-rg0-cc0-pg0.json",
		},
		"page/dict-page-page-0-max-decompressed-size-below-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 27}, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			errMsg: "exceeds maximum allowed size 27",
		},
		"page/dict-page-page-1-max-page-size-at-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: 53}, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(1)},
			golden: "inspect-dict-page-rg0-cc0-pg1.json",
		},
		"page/dict-page-page-1-max-page-size-below-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxPageSize: 52}, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(1)},
			errMsg: "exceeds limit 52",
		},
		"page/dict-page-page-1-max-decompressed-size-at-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 28}, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(1)},
			golden: "inspect-dict-page-rg0-cc0-pg1.json",
		},
		"page/dict-page-page-1-max-decompressed-size-below-page": {
			cmd:    Cmd{ReadOption: pio.ReadOption{MaxDecompressedSize: 27}, URI: "dict-page.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(1)},
			errMsg: "exceeds maximum allowed size 27",
		},
		"page/row-group-page-5": {
			cmd:    Cmd{ReadOption: rOpt, URI: "row-group.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(5)},
			golden: "inspect-row-group-rg0-cc0-pg5.json",
		},
		"page/encrypted-columns-cc4-page-1": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey, ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey}}, URI: "encrypted-columns.parquet", RowGroup: new(0), ColumnChunk: new(4), Page: new(1)},
			golden: "inspect-enc-columns-rg0-cc4-pg1.json",
		},
		"page/encrypted-columns-cc4-dictionary": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey, ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey}}, URI: "encrypted-columns.parquet", RowGroup: new(0), ColumnChunk: new(4), Page: new(0)},
			golden: "inspect-enc-columns-rg0-cc4-pg0.json",
		},
		"page/encrypted-columns-cc4-no-key": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey}, URI: "encrypted-columns.parquet", RowGroup: new(0), ColumnChunk: new(4), Page: new(1)},
			errMsg: "decryption key required for column",
		},
		"page/encrypted-uniform-cc0-page-0": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey}, URI: "uniform-encryption.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)},
			golden: "inspect-enc-uniform-rg0-cc0-pg0.json",
		},
		"page/repeated-row-group-rg1-page-1": {
			cmd:    Cmd{ReadOption: rOpt, URI: "repeated-row-group.parquet", RowGroup: new(1), ColumnChunk: new(1), Page: new(1)},
			golden: "inspect-repeated-row-group-rg1-cc1-pg1.json",
		},
		"page/repeated-row-group-rg2-page-0": {
			cmd:    Cmd{ReadOption: rOpt, URI: "repeated-row-group.parquet", RowGroup: new(2), ColumnChunk: new(1), Page: new(0)},
			golden: "inspect-repeated-row-group-rg2-cc1-pg0.json",
		},
		"page/negative-page-index": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(-1)},
			errMsg: "page index -1 out of range",
		},
		"page/out-of-range-page": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(999)},
			errMsg: "page index 999 out of range",
		},
		"page/without-row-group-and-column": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", Page: new(0)},
			errMsg: "--page requires both --row-group and --column-chunk",
		},
		"page/without-column": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), Page: new(0)},
			errMsg: "--page requires both --row-group and --column-chunk",
		},
		"page/negative-row-group": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(-1), ColumnChunk: new(0), Page: new(0)},
			errMsg: "row group index -1 out of range",
		},
		"page/out-of-range-row-group": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(999), ColumnChunk: new(0), Page: new(0)},
			errMsg: "row group index 999 out of range",
		},
		"page/negative-column-chunk": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(-1), Page: new(0)},
			errMsg: "column chunk index -1 out of range",
		},
		"page/out-of-range-column-chunk": {
			cmd:    Cmd{ReadOption: rOpt, URI: "good.parquet", RowGroup: new(0), ColumnChunk: new(999), Page: new(0)},
			errMsg: "column chunk index 999 out of range",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			if tc.errMsg == "" {
				t.Parallel()
			}
			tc.cmd.URI = "../../testdata/" + tc.cmd.URI
			if tc.errMsg != "" {
				err := tc.cmd.Run(context.Background())
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				tc.golden = "../../testdata/golden/" + tc.golden
				stdout, stderr := testutils.CaptureStdoutStderr(func() {
					require.NoError(t, tc.cmd.Run(context.Background()))
				})
				require.Equal(t, testutils.LoadExpected(t, tc.golden), stdout)
				require.Equal(t, "", stderr)
			}
		})
	}
}

// Not parallel, so the allocation count covers this command alone.
func TestInspectPageIndexPastEOF(t *testing.T) {
	cmd := Cmd{URI: "../../testdata/page-index-past-eof.parquet", RowGroup: new(0), ColumnChunk: new(0), Page: new(0)}
	var runErr error
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	stdout, stderr := testutils.CaptureStdoutStderr(func() {
		runErr = cmd.Run(context.Background())
	})
	runtime.ReadMemStats(&after)
	require.NoError(t, runErr)
	require.Empty(t, stderr)

	// The offset index is optional for page inspection, so the page still reads without it.
	var page struct {
		Values []string `json:"values"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &page))
	require.Equal(t, []string{"nike"}, page.Values)
	// The index claims 1 GiB; it must be rejected rather than allocated.
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<20))
}

func TestInspectEncrypted(t *testing.T) {
	encReadOption := pio.ReadOption{
		FooterKey:  encFooterKey,
		ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey},
	}
	testCases := map[string]Cmd{
		"footer": {
			ReadOption: encReadOption,
			URI:        "../../testdata/encrypted-footer.parquet",
		},
		"columns": {
			ReadOption: encReadOption,
			URI:        "../../testdata/encrypted-columns.parquet",
		},
		"uniform": {
			ReadOption: pio.ReadOption{FooterKey: encFooterKey},
			URI:        "../../testdata/uniform-encryption.parquet",
		},
		"aad": {
			ReadOption: pio.ReadOption{
				FooterKey:  encFooterKey,
				ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey},
				AADPrefix:  encAADPrefix,
			},
			URI: "../../testdata/encrypted-aad.parquet",
		},
	}

	for name, cmd := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stdout, stderr := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, cmd.Run(context.Background()))
			})
			require.Contains(t, stdout, `"totalRows":50`)
			require.Equal(t, "", stderr)
		})
	}
}

func TestBuildStatistics(t *testing.T) {
	cmd := Cmd{}

	testCases := map[string]struct {
		statistics *format.Statistics
		schemaNode *pschema.SchemaNode
		want       map[string]any
	}{
		"all-fields": {
			statistics: &format.Statistics{
				NullCount:       new(int64(10)),
				DistinctCount:   new(int64(5)),
				MinValue:        []byte{1, 0, 0, 0},
				MaxValue:        []byte{100, 0, 0, 0},
				IsMinValueExact: new(false),
				IsMaxValueExact: new(true),
			},
			schemaNode: &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Type: format.TypePtr(format.Type_INT32),
				},
			},
			want: map[string]any{
				"nullCount":       int64(10),
				"distinctCount":   int64(5),
				"minValue":        int32(1),
				"maxValue":        int32(100),
				"isMinValueExact": false,
				"isMaxValueExact": true,
			},
		},
		"without-distinct-count": {
			statistics: &format.Statistics{
				NullCount: new(int64(10)),
				MinValue:  []byte{1, 0, 0, 0},
				MaxValue:  []byte{100, 0, 0, 0},
			},
			schemaNode: &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Type: format.TypePtr(format.Type_INT32),
				},
			},
			want: map[string]any{
				"nullCount": int64(10),
				"minValue":  int32(1),
				"maxValue":  int32(100),
			},
		},
		"without-null-count": {
			statistics: &format.Statistics{
				DistinctCount: new(int64(5)),
				MinValue:      []byte{1, 0, 0, 0},
				MaxValue:      []byte{100, 0, 0, 0},
			},
			schemaNode: &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Type: format.TypePtr(format.Type_INT32),
				},
			},
			want: map[string]any{
				"distinctCount": int64(5),
				"minValue":      int32(1),
				"maxValue":      int32(100),
			},
		},
		"nil-schema-node": {
			statistics: &format.Statistics{
				NullCount:     new(int64(10)),
				DistinctCount: new(int64(5)),
			},
			schemaNode: nil,
			want: map[string]any{
				"nullCount":     int64(10),
				"distinctCount": int64(5),
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			result := cmd.buildStatistics(tc.statistics, tc.schemaNode)
			require.Equal(t, tc.want, result)
		})
	}
}

func TestResolvePathInSchema(t *testing.T) {
	cmd := Cmd{}

	testCases := map[string]struct {
		pathInSchema []string
		inExNameMap  map[string][]string
		want         []string
	}{
		"found-in-map": {
			pathInSchema: []string{"col1"},
			inExNameMap: map[string][]string{
				"col1": {
					"ExternalCol1",
				},
			},
			want: []string{"ExternalCol1"},
		},
		"not-found-in-map": {
			pathInSchema: []string{"col2"},
			inExNameMap: map[string][]string{
				"col1": {
					"ExternalCol1",
				},
			},
			want: []string{"col2"},
		},
		"nested-path-found": {
			pathInSchema: []string{"parent", "child"},
			inExNameMap: map[string][]string{
				"parent" + pio.PathDelimiter + "child": {"ExternalParent", "ExternalChild"},
			},
			want: []string{"ExternalParent", "ExternalChild"},
		},
		"nested-path-not-found": {
			pathInSchema: []string{"parent", "child"},
			inExNameMap: map[string][]string{
				"other" + pio.PathDelimiter + "path": {"External"},
			},
			want: []string{"parent", "child"},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			result := cmd.resolvePathInSchema(tc.pathInSchema, tc.inExNameMap)
			require.Equal(t, tc.want, result)
		})
	}
}

func TestAddTypeInformation(t *testing.T) {
	cmd := Cmd{}

	testCases := map[string]struct {
		output     map[string]any
		schemaNode *pschema.SchemaNode
		want       map[string]any
	}{
		"with-converted-and-logical-type": {
			output: map[string]any{},
			schemaNode: &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Type:          format.TypePtr(format.Type_INT32),
					ConvertedType: format.ConvertedTypePtr(format.ConvertedType_DATE),
					LogicalType: &format.LogicalType{
						DATE: &format.DateType{},
					},
				},
			},
			want: map[string]any{
				"convertedType": "convertedtype=DATE",
				"logicalType":   "logicaltype=DATE",
			},
		},
		"nil-schema-node": {
			output:     map[string]any{},
			schemaNode: nil,
			want:       map[string]any{},
		},
		"no-types": {
			output: map[string]any{},
			schemaNode: &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Type: format.TypePtr(format.Type_INT32),
				},
			},
			want: map[string]any{},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cmd.addTypeInformation(tc.output, tc.schemaNode)
			require.Equal(t, tc.want, tc.output)
		})
	}
}

func TestConvertPageHeaderInfo(t *testing.T) {
	cmd := Cmd{}

	testCases := map[string]struct {
		headerInfo parquet.PageHeaderInfo
		schemaNode *pschema.SchemaNode
		want       PageInfo
	}{
		"data-page-without-crc": {
			headerInfo: parquet.PageHeaderInfo{
				Index:            0,
				Offset:           1000,
				PageType:         format.PageType_DATA_PAGE,
				CompressedSize:   500,
				UncompressedSize: 600,
				NumValues:        100,
				Encoding:         format.Encoding_PLAIN,
				DefLevelEncoding: format.Encoding_RLE,
				RepLevelEncoding: format.Encoding_RLE,
				HasCRC:           false,
				HasStatistics:    false,
			},
			schemaNode: &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Type: format.TypePtr(format.Type_INT32),
				},
			},
			want: PageInfo{
				Index:                   0,
				Offset:                  1000,
				Type:                    format.PageType_DATA_PAGE,
				CompressedSize:          500,
				UncompressedSize:        600,
				NumValues:               new(int32(100)),
				Encoding:                new(format.Encoding_PLAIN),
				DefinitionLevelEncoding: new(format.Encoding_RLE),
				RepetitionLevelEncoding: new(format.Encoding_RLE),
			},
		},
		"dictionary-page-with-nil-is-sorted": {
			headerInfo: parquet.PageHeaderInfo{
				Index:            1,
				Offset:           2000,
				PageType:         format.PageType_DICTIONARY_PAGE,
				CompressedSize:   300,
				UncompressedSize: 400,
				NumValues:        50,
				Encoding:         format.Encoding_PLAIN,
				HasCRC:           true,
				CRC:              12345,
				IsSorted:         nil,
			},
			schemaNode: &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Type: format.TypePtr(format.Type_BYTE_ARRAY),
				},
			},
			want: PageInfo{
				Index:            1,
				Offset:           2000,
				Type:             format.PageType_DICTIONARY_PAGE,
				CompressedSize:   300,
				UncompressedSize: 400,
				HasCrc:           true,
				Crc:              "00003039",
				NumValues:        new(int32(50)),
				Encoding:         new(format.Encoding_PLAIN),
			},
		},
		"index-page": {
			headerInfo: parquet.PageHeaderInfo{
				Index:            2,
				Offset:           3000,
				PageType:         format.PageType_INDEX_PAGE,
				CompressedSize:   200,
				UncompressedSize: 250,
				HasCRC:           false,
			},
			schemaNode: &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Type: format.TypePtr(format.Type_INT32),
				},
			},
			want: PageInfo{
				Index:            2,
				Offset:           3000,
				Type:             format.PageType_INDEX_PAGE,
				CompressedSize:   200,
				UncompressedSize: 250,
				Note:             "Index page (column index)",
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			result := cmd.convertPageHeaderInfo(tc.headerInfo, tc.schemaNode)
			require.Equal(t, tc.want, result)
		})
	}
}

func TestPrintJSON(t *testing.T) {
	cmd := Cmd{}

	testCases := map[string]struct {
		data      any
		wantError bool
		errMsg    string
	}{
		"valid-map": {
			data: map[string]any{
				"key1": "value1",
				"key2": 42,
			},
			wantError: false,
		},
		"valid-slice": {
			data: []any{
				"item1",
				"item2",
			},
			wantError: false,
		},
		"invalid-data": {
			data:      make(chan int),
			wantError: true,
			errMsg:    "unsupported type",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := cmd.printJSON(tc.data)
			if tc.wantError {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestReadPageValuesEdgeCases(t *testing.T) {
	cmd := Cmd{}

	t.Run("index-page-returns-empty", func(t *testing.T) {
		pages := []PageInfo{{Type: format.PageType_INDEX_PAGE}}

		values, err := cmd.readPageValues(context.Background(), nil, 0, 0, nil, pages, 0)
		require.NoError(t, err)
		require.Equal(t, []any{}, values)
	})

	t.Run("page-index-out-of-range", func(t *testing.T) {
		pages := []PageInfo{{Type: format.PageType_DATA_PAGE}}

		_, err := cmd.readPageValues(context.Background(), nil, 0, 0, nil, pages, 5)
		require.Error(t, err)
		require.Contains(t, err.Error(), "page index 5 out of range")
	})

	t.Run("nil-num-values-error", func(t *testing.T) {
		fileReader, err := pio.NewParquetFileReader(context.Background(), "../../testdata/good.parquet", pio.ReadOption{})
		require.NoError(t, err)
		defer func() { _ = fileReader.PFile.Close() }()

		col := fileReader.Footer.RowGroups[0].Columns[0]
		pathKey := strings.Join(col.MetaData.PathInSchema, pio.PathDelimiter)

		schemaRoot, err := pschema.NewSchemaTree(context.Background(), fileReader, pschema.SchemaOption{})
		require.NoError(t, err)
		schemaNode := schemaRoot.GetPathMap()[pathKey]

		pages := []PageInfo{{Type: format.PageType_DATA_PAGE, NumValues: nil}}

		_, err = cmd.readPageValues(context.Background(), fileReader, 0, 0, schemaNode, pages, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unable to get numValues for page")
	})
}

func TestReadPagesError(t *testing.T) {
	tmpFile := t.TempDir() + "/truncated.parquet"
	data, err := os.ReadFile("../../testdata/good.parquet")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(tmpFile, data, 0o644))

	pr, err := pio.NewParquetFileReader(context.Background(), tmpFile, pio.ReadOption{})
	require.NoError(t, err)
	defer func() { _ = pr.PFile.Close() }()

	schemaRoot, err := pschema.NewSchemaTree(context.Background(), pr, pschema.SchemaOption{SkipPageEncoding: true})
	require.NoError(t, err)

	pathKey := strings.Join(pr.Footer.RowGroups[0].Columns[0].MetaData.PathInSchema, pio.PathDelimiter)
	schemaNode := schemaRoot.GetPathMap()[pathKey]

	// Nullify column metadata so readAllPageHeaders returns an error; the library reads its own footer.
	pr.Reader.Footer().RowGroups[0].Columns[0].MetaData = nil

	_, err = Cmd{}.readPages(context.Background(), pr, 0, 0, schemaNode)
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to read page headers")
}

func TestRunCorruptFile(t *testing.T) {
	tmpFile := t.TempDir() + "/corrupt.parquet"
	require.NoError(t, os.WriteFile(tmpFile, []byte("not a parquet file"), 0o644))

	err := Cmd{ReadOption: pio.ReadOption{}, URI: tmpFile}.Run(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "read footer")
}

func TestReadDictionaryPageValuesError(t *testing.T) {
	const fixture = "../../testdata/dict-page.parquet"
	pr, err := pio.NewParquetFileReader(context.Background(), fixture, pio.ReadOption{})
	require.NoError(t, err)
	columnMeta := pr.Footer.RowGroups[0].Columns[0].MetaData
	pio.CloseParquetFileReader(pr)
	require.True(t, columnMeta.IsSetDictionaryPageOffset())

	// Garble the dictionary page header; the reader holds a small file whole once open, so this happens first.
	data, err := os.ReadFile(fixture)
	require.NoError(t, err)
	copy(data[columnMeta.GetDictionaryPageOffset():], bytes.Repeat([]byte{0xff}, 8))
	tmpFile := filepath.Join(t.TempDir(), "dict-error.parquet")
	require.NoError(t, os.WriteFile(tmpFile, data, 0o600))

	pr, err = pio.NewParquetFileReader(context.Background(), tmpFile, pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(pr)
	schemaRoot, err := pschema.NewSchemaTree(context.Background(), pr, pschema.SchemaOption{SkipPageEncoding: true})
	require.NoError(t, err)
	schemaNode := schemaRoot.GetPathMap()[strings.Join(columnMeta.PathInSchema, pio.PathDelimiter)]

	_, err = Cmd{}.readDictionaryPageValues(context.Background(), pr, 0, 0, schemaNode)
	require.ErrorContains(t, err, "failed to read dictionary page values")
}
