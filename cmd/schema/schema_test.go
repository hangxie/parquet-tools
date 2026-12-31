package schema_test

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	"github.com/hangxie/parquet-tools/cmd/schema"
	pio "github.com/hangxie/parquet-tools/io"
)

var (
	encFooterKey = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
	encDoubleKey = "MTIzNDU2Nzg5MDEyMzQ1MA=="
	encFloatKey  = "MTIzNDU2Nzg5MDEyMzQ1MQ=="
	encAADPrefix = new("dGVzdGVy")
	encWrongKey  = "d3Jvbmd3cm9uZ3dyb25nMQ=="
)

func TestCmd(t *testing.T) {
	rOpt := pio.ReadOption{}
	// Same keys testdata/gen/encrypted-bloom-filter writes the fixture with.
	encFooterKey := "MDEyMzQ1Njc4OTAxMjM0NQ=="
	encColumnKey := "MTIzNDU2Nzg5MDEyMzQ1MA=="
	testCases := map[string]struct {
		cmd    schema.Cmd
		golden string
		errMsg string
	}{
		// error cases
		"invalid-uri": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "foobar", URI: "dummy://location"},
			errMsg: "unknown location scheme",
		},
		"invalid-format": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "foobar", URI: "../../testdata/good.parquet"},
			errMsg: "unknown schema format",
		},
		"go-map-value": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "../../testdata/map-composite-value.parquet"},
			errMsg: "go struct does not support LIST as MAP value in [Parquet_go_root.Scores]",
		},
		"go-list-value": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "../../testdata/list-of-list.parquet"},
			errMsg: "go struct does not support LIST of LIST in [Parquet_go_root.Lol]",
		},
		"go-old-style-list": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "../../testdata/old-style-list.parquet"},
			errMsg: "go struct does not support LIST of LIST in [My_record.First.Second.A]",
		},
		"csv-nested": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "csv", URI: "../../testdata/csv-nested.parquet"},
			errMsg: "CSV supports flat schema only",
		},
		"csv-optional": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "csv", URI: "../../testdata/csv-optional.parquet"},
			errMsg: "CSV does not support optional column",
		},
		"csv-repeated": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "csv", URI: "../../testdata/csv-repeated.parquet"},
			errMsg: "CSV does not support column in LIST type",
		},
		// encrypted error cases
		"encrypted-footer-no-key": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "../../testdata/encrypted-footer.parquet"},
			errMsg: "decryption key required for footer",
		},
		"encrypted-footer-wrong-key": {
			cmd:    schema.Cmd{ReadOption: pio.ReadOption{FooterKey: &encWrongKey}, Format: "json", URI: "../../testdata/encrypted-footer.parquet"},
			errMsg: "decrypt",
		},
		// Mixed plaintext/encrypted: schema only needs the plaintext-signed footer,
		// so no keys at all are required even when columns are encrypted.
		"enc-columns-no-keys": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "encrypted-columns.parquet"},
			golden: "schema-enc-columns-json.json",
		},
		// good cases - URI will be prefixed with "../../testdata/"
		"raw": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "raw", URI: "all-types.parquet"},
			golden: "schema-all-types-raw.json",
		},
		"json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "all-types.parquet"},
			golden: "schema-all-types-json.json",
		},
		"go": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "all-types.parquet"},
			golden: "schema-all-types-go.txt",
		},
		"csv": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "csv", URI: "csv-good.parquet"},
			golden: "schema-csv-good.txt",
		},
		"raw-map-value-list": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "raw", URI: "map-composite-value.parquet"},
			golden: "schema-map-composite-value-raw.json",
		},
		"json-map-value-list": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "map-composite-value.parquet"},
			golden: "schema-map-composite-value-json.json",
		},
		"json-map-value-map": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "map-value-map.parquet"},
			golden: "schema-map-value-map-json.json",
		},
		"json-list-map-layout": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "list-map-layout.parquet"},
			golden: "schema-list-map-layout-json.json",
		},
		"json-map-key-types": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "map-key-types.parquet"},
			golden: "schema-map-key-types-json.json",
		},
		// Sibling columns shoe_brand and Shoe_brand share one Go name, so one gets a numeric suffix.
		"case-colliding-columns-json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "case-colliding-columns.parquet"},
			golden: "schema-case-colliding-columns-json.json",
		},
		"case-colliding-columns-go": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "case-colliding-columns.parquet"},
			golden: "schema-case-colliding-columns-go.txt",
		},
		// An OPTIONAL VARIANT is a pointer, also as a LIST element or MAP value.
		"variant-layouts-go": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "variant-layouts.parquet"},
			golden: "schema-variant-layouts-go.txt",
		},
		"go-repeated-root": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "repeated-root.parquet"},
			golden: "schema-repeated-root-go.txt",
		},
		"go-list-map-layout": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "list-map-layout.parquet"},
			golden: "schema-list-map-layout-go.txt",
		},
		"pargo-prefix-flat": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "pargo-prefix-flat.parquet"},
			golden: "schema-pargo-prefix-flat-go.txt",
		},
		"pargo-prefix-nested": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "pargo-prefix-nested.parquet"},
			golden: "schema-pargo-prefix-nested-go.txt",
		},
		"geospatial-go": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "geospatial.parquet"},
			golden: "schema-geospatial-go.txt",
		},
		"geospatial-json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "geospatial.parquet"},
			golden: "schema-geospatial-json.json",
		},
		"geospatial-raw": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "raw", URI: "geospatial.parquet"},
			golden: "schema-geospatial-raw.json",
		},
		"zero-column-json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "zero-column.parquet"},
			golden: "schema-zero-column-json.json",
		},
		"zero-column-go": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "zero-column.parquet"},
			golden: "schema-zero-column-go.txt",
		},
		"camel-case": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", CamelCase: true, URI: "good.parquet"},
			golden: "schema-good-go-camel-case.txt",
		},
		"skip-page-encoding": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", SkipPageEncoding: true, URI: "good.parquet"},
			golden: "schema-good-skip-page-encoding.json",
		},
		"skip-page-encoding-raw": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "raw", SkipPageEncoding: true, URI: "good.parquet"},
			golden: "schema-good-skip-page-encoding-raw.json",
		},
		"skip-page-encoding-go": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", SkipPageEncoding: true, URI: "good.parquet"},
			golden: "schema-good-skip-page-encoding-go.txt",
		},
		"unknown-type-raw": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "raw", URI: "unknown-type.parquet"},
			golden: "schema-unknown-type-raw.json",
		},
		"unknown-type-json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "unknown-type.parquet"},
			golden: "schema-unknown-type-json.json",
		},
		"unknown-type-go": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "unknown-type.parquet"},
			golden: "schema-unknown-type-go.txt",
		},
		// The column's physical type is -7, which the format does not define.
		"unknown-physical-type-raw": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "raw", URI: "PARQUET-1481.parquet"},
			golden: "schema-parquet-1481-raw.json",
		},
		"unknown-physical-type-json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "PARQUET-1481.parquet"},
			golden: "schema-parquet-1481-json.json",
		},
		// Its data page holds more values than the column chunk declares, but its encoding can be read.
		"broken-page-count-json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "ARROW-RS-GH-6229-LEVELS.parquet"},
			golden: "schema-arrow-rs-gh-6229-json.json",
		},
		"bloom-filter-raw": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "raw", URI: "bloom-filter.parquet"},
			golden: "schema-bloom-filter-raw.json",
		},
		"bloom-filter-json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "bloom-filter.parquet"},
			golden: "schema-bloom-filter-json.json",
		},
		"bloom-filter-go": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "go", URI: "bloom-filter.parquet"},
			golden: "schema-bloom-filter-go.txt",
		},
		// Without the column key the filter cannot be sized, so it keeps
		// bloomfilter and loses bloomfiltersize rather than failing the command.
		"encrypted-bloom-filter-json": {
			cmd:    schema.Cmd{ReadOption: rOpt, Format: "json", URI: "encrypted-bloom-filter.parquet"},
			golden: "schema-encrypted-bloom-filter-json.json",
		},
		// The footer key sizes the footer-key column; ID needs its own and degrades.
		"encrypted-bloom-filter-footer-key-json": {
			cmd: schema.Cmd{
				ReadOption: pio.ReadOption{FooterKey: &encFooterKey},
				Format:     "json", URI: "encrypted-bloom-filter.parquet",
			},
			golden: "schema-encrypted-bloom-filter-footer-key-json.json",
		},
		// The same file with every key at hand sizes every filter.
		"encrypted-bloom-filter-keyed-json": {
			cmd: schema.Cmd{
				ReadOption: pio.ReadOption{FooterKey: &encFooterKey, ColumnKeys: []string{"ID=" + encColumnKey}},
				Format:     "json", URI: "encrypted-bloom-filter.parquet",
			},
			golden: "schema-encrypted-bloom-filter-keyed-json.json",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			if tc.errMsg == "" {
				t.Parallel()
			}
			cmd := tc.cmd
			if tc.golden != "" {
				cmd.URI = "../../testdata/" + tc.cmd.URI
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

func TestCmdEncrypted(t *testing.T) {
	encReadOption := pio.ReadOption{
		FooterKey:  encFooterKey,
		ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey},
	}
	testCases := map[string]schema.Cmd{
		"footer": {
			ReadOption: encReadOption,
			Format:     "json",
			URI:        "../../testdata/encrypted-footer.parquet",
		},
		"columns": {
			ReadOption: encReadOption,
			Format:     "json",
			URI:        "../../testdata/encrypted-columns.parquet",
		},
		"uniform": {
			ReadOption: pio.ReadOption{FooterKey: encFooterKey},
			Format:     "json",
			URI:        "../../testdata/uniform-encryption.parquet",
		},
		"aad": {
			ReadOption: pio.ReadOption{
				FooterKey:  encFooterKey,
				ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey},
				AADPrefix:  encAADPrefix,
			},
			Format: "json",
			URI:    "../../testdata/encrypted-aad.parquet",
		},
	}

	for name, cmd := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stdout, stderr := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, cmd.Run(context.Background()))
			})
			require.Contains(t, stdout, "double_field")
			require.Contains(t, stdout, "float_field")
			require.Equal(t, "", stderr)
		})
	}
}

func BenchmarkSchemaCmd(b *testing.B) {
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

	cmd := schema.Cmd{
		ReadOption: pio.ReadOption{},
		Format:     "json",
		URI:        "../../build/benchmark.parquet",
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
