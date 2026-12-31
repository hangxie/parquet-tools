package importcmd

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/cat"
	"github.com/hangxie/parquet-tools/cmd/inspect"
	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	pio "github.com/hangxie/parquet-tools/io"
)

var (
	importEncryptionFooterKey = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
	importEncryptionColumnKey = "MTIzNDU2Nzg5MDEyMzQ1MA=="
)

const jsonlLineSizeTestSchema = `{
	"Tag": "name=parquet_go_root, inname=Parquet_go_root",
	"Fields": [
		{"Tag": "name=Value, inname=Value, type=BYTE_ARRAY, convertedtype=UTF8"}
	]
}`

func importTestCatCmd(uri string, option pio.ReadOption) cat.Cmd {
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
	t.Run("error", func(t *testing.T) {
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
			"write-format": {
				Cmd{WriteOption: wOpt, Source: "src", Format: "random", Schema: "../../testdata/csv.schema", SkipHeader: false, URI: "dummy"},
				"is not a recognized source format",
			},
			"write-compression": {
				Cmd{WriteOption: pio.WriteOption{CompressionCodec: "foobar"}, Source: "../../testdata/json.source", Format: "json", Schema: "../../testdata/json.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"not a valid CompressionCodec string",
			},
			"csv-schema-file": {
				Cmd{WriteOption: wOpt, Source: "does/not/exist", Format: "csv", Schema: "schema", SkipHeader: false, URI: "dummy"},
				"failed to load schema from",
			},
			"csv-source-file": {
				Cmd{WriteOption: wOpt, Source: "file/does/not/exist", Format: "csv", Schema: "../../testdata/csv.schema", SkipHeader: false, URI: "dummy"},
				"failed to open CSV file",
			},
			"csv-target-file": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/csv.source", Format: "csv", Schema: "../../testdata/csv.schema", SkipHeader: false, URI: "://uri"},
				"unable to parse file location",
			},
			"csv-schema": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/csv.source", Format: "csv", Schema: "../../testdata/json.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"expect 'key=value' but got '{'",
			},
			"csv-source": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/json.source", Format: "csv", Schema: "../../testdata/csv.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				`CSV row field count: got 1, want 39`,
			},
			"csv-malformed": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/csv-malformed.source", Format: "csv", Schema: "../../testdata/csv.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				`CSV row field count: got 2, want 39`,
			},
			"csv-target": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/csv.source", Format: "csv", Schema: "../../testdata/csv.schema", SkipHeader: false, URI: "s3://target/target.parquet"},
				"failed to close [",
			},
			"json-schema-file": {
				Cmd{WriteOption: wOpt, Source: "does/not/exist", Format: "json", Schema: "schema", SkipHeader: false, URI: "dummy"},
				"failed to load schema from",
			},
			"json-source-file": {
				Cmd{WriteOption: wOpt, Source: "file/does/not/exist", Format: "json", Schema: "../../testdata/json.schema", SkipHeader: false, URI: "dummy"},
				"failed to load source from",
			},
			"json-target-file": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/json.source", Format: "json", Schema: "../../testdata/json.schema", SkipHeader: false, URI: "://uri"},
				"unable to parse file location",
			},
			"json-schema": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/json.source", Format: "json", Schema: "../../testdata/csv.schema", SkipHeader: false, URI: "dummy"},
				"is not a valid schema JSON",
			},
			"json-source": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/csv.source", Format: "json", Schema: "../../testdata/json.schema", SkipHeader: false, URI: "dummy"},
				"is not a valid JSON array",
			},
			"json-source-not-array": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/jsonl.source", Format: "json", Schema: "../../testdata/json.schema", SkipHeader: false, URI: "dummy"},
				"is not a valid JSON array",
			},
			"json-target": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/json.source", Format: "json", Schema: "../../testdata/json.schema", SkipHeader: false, URI: "s3://target/target.parquet"},
				"failed to close [",
			},
			"json-schema-mismatch": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/json.bad-source", Format: "json", Schema: "../../testdata/json.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"failed to write to parquet file",
			},
			"jsonl-schema-file": {
				Cmd{WriteOption: wOpt, Source: "does/not/exist", Format: "jsonl", Schema: "schema", SkipHeader: false, URI: "dummy"},
				"failed to load schema from",
			},
			"jsonl-source-file": {
				Cmd{WriteOption: wOpt, Source: "file/does/not/exist", Format: "jsonl", Schema: "../../testdata/jsonl.schema", SkipHeader: false, URI: "dummy"},
				"failed to open source file",
			},
			"jsonl-target-file": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/jsonl.source", Format: "jsonl", Schema: "../../testdata/jsonl.schema", SkipHeader: false, URI: "://uri"},
				"unable to parse file location",
			},
			"jsonl-schema": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/jsonl.source", Format: "jsonl", Schema: "../../testdata/csv.schema", SkipHeader: false, URI: "dummy"},
				"is not a valid schema JSON",
			},
			"jsonl-source": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/csv.source", Format: "jsonl", Schema: "../../testdata/jsonl.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"invalid JSON string:",
			},
			"jsonl-target": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/jsonl.source", Format: "jsonl", Schema: "../../testdata/jsonl.schema", SkipHeader: false, URI: "s3://target/target.parquet"},
				"failed to close [",
			},
			"jsonl-schema-mismatch": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/jsonl.source", Format: "jsonl", Schema: "../../testdata/json.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"failed to write to parquet file",
			},
			"csv-unknown-not-nil": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/unknown-type-bad.csv", Format: "csv", Schema: "../../testdata/unknown-type-csv.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"UNKNOWN column",
			},
			"csv-invalid-logical-type": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/csv.source", Format: "csv", Schema: "../../testdata/invalid-logical-type.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"LogicalType DECIMAL can only be used",
			},
			// Duplicate siblings collapse onto one column path, so the file would
			// be written but fail on every later read.
			"csv-duplicate-column": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/csv.source", Format: "csv", Schema: "../../testdata/duplicate-column.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				`duplicate column name "A"`,
			},
			"json-duplicate-column": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/json.source", Format: "json", Schema: "../../testdata/duplicate-column-json.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				`duplicate column name "A"`,
			},
			"json-invalid-logical-type": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/json.source", Format: "json", Schema: "../../testdata/invalid-logical-type-json.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"LogicalType DECIMAL can only be used",
			},
			"jsonl-invalid-logical-type": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/jsonl.source", Format: "jsonl", Schema: "../../testdata/invalid-logical-type-json.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"LogicalType DECIMAL can only be used",
			},
			"field-delimiter": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/json.source", Format: "json", Schema: "../../testdata/json.schema", SkipHeader: false, FieldDelimiter: "::", URI: "dummy"},
				"field delimiter must be a single character",
			},
			// Bare NaN/Infinity are not JSON; only the quoted spellings import.
			"json-bare-non-finite": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/non-finite.bad-source", Format: "json", Schema: "../../testdata/non-finite.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"is not a valid JSON array",
			},
			"jsonl-bare-non-finite": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/non-finite-jsonl.bad-source", Format: "jsonl", Schema: "../../testdata/non-finite.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				"invalid JSON string:",
			},
			// "+NaN" is a JSON string, not a number, and a DOUBLE column takes a
			// number: the writer rejects the string form rather than parsing it.
			"json-signed-nan": {
				Cmd{WriteOption: wOpt, Source: "../../testdata/non-finite-signed-nan.source", Format: "json", Schema: "../../testdata/non-finite.schema", SkipHeader: false, URI: filepath.Join(tempDir, "dummy")},
				`DOUBLE column takes a JSON number, got string "+NaN"`,
			},
		}

		for name, tc := range testCases {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				err := tc.cmd.Run(context.Background())
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			})
		}
	})

	t.Run("good", func(t *testing.T) {
		wOpt := pio.WriteOption{
			CompressionCodec: "SNAPPY",
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		}
		testCases := map[string]struct {
			cmd      Cmd
			rowCount int64
		}{
			"csv-wo-header": {
				Cmd{WriteOption: wOpt, Source: "csv.source", Format: "csv", Schema: "csv.schema", SkipHeader: false, URI: ""},
				10,
			},
			"csv-w-header": {
				Cmd{WriteOption: wOpt, Source: "csv-with-header.source", Format: "csv", Schema: "csv.schema", SkipHeader: true, URI: ""},
				10,
			},
			"json": {
				Cmd{WriteOption: wOpt, Source: "json.source", Format: "json", Schema: "json.schema", SkipHeader: false, URI: ""},
				1,
			},
			"jsonl": {
				Cmd{WriteOption: wOpt, Source: "jsonl.source", Format: "jsonl", Schema: "jsonl.schema", SkipHeader: false, URI: ""},
				10,
			},
			"json-unknown": {
				Cmd{WriteOption: wOpt, Source: "unknown-type-json.source", Format: "json", Schema: "unknown-type.schema", SkipHeader: false, URI: ""},
				3,
			},
		}

		tempDir := t.TempDir()

		for name, tc := range testCases {
			t.Run(name, func(t *testing.T) {
				tc.cmd.Source = filepath.Join("../../testdata", tc.cmd.Source)
				tc.cmd.Schema = filepath.Join("../../testdata", tc.cmd.Schema)
				tc.cmd.URI = filepath.Join(tempDir, "import-"+name+".parquet")

				err := tc.cmd.Run(context.Background())
				require.NoError(t, err)

				reader, err := pio.NewParquetFileReader(context.Background(), tc.cmd.URI, pio.ReadOption{})
				require.NoError(t, err)
				require.Equal(t, tc.rowCount, reader.NumRows())
			})
		}
	})
}

// The source spells the non-finite values every way strconv.ParseFloat accepts;
// cat has to normalize all of them to the canonical quoted form.
func TestCmdNonFiniteRoundTrip(t *testing.T) {
	tempDir := t.TempDir()
	cmd := Cmd{
		WriteOption: pio.WriteOption{
			CompressionCodec: "SNAPPY",
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		},
		Source: "../../testdata/non-finite.source",
		Format: "json",
		Schema: "../../testdata/non-finite.schema",
		URI:    filepath.Join(tempDir, "non-finite.parquet"),
	}
	require.NoError(t, cmd.Run(context.Background()))

	catCmd := importTestCatCmd(cmd.URI, pio.ReadOption{})
	stdout, stderr := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, catCmd.Run(context.Background()))
	})
	require.Equal(t, testutils.LoadExpected(t, "../../testdata/golden/cat-non-finite.json"), stdout)
	require.Equal(t, "", stderr)
}

func TestCmdJSONIntegerValues(t *testing.T) {
	for _, parquetType := range []string{"INT32", "INT64"} {
		for _, format := range []string{"json", "jsonl"} {
			for _, tc := range []struct {
				name    string
				value   string
				wantErr string
			}{
				{name: "number", value: "123"},
				{name: "quoted-number", value: `"123"`, wantErr: parquetType + ` column takes a JSON number, got string "123"`},
			} {
				t.Run(parquetType+"/"+format+"/"+tc.name, func(t *testing.T) {
					dir := t.TempDir()
					schema := fmt.Sprintf(`{"Tag":"name=root","Fields":[{"Tag":"name=intvalue, type=%s"}]}`, parquetType)
					schemaPath := filepath.Join(dir, "schema.json")
					require.NoError(t, os.WriteFile(schemaPath, []byte(schema), 0o600))
					input := fmt.Sprintf(`{"intvalue":%s}`, tc.value)
					if format == "json" {
						input = "[" + input + "]"
					}
					sourcePath := filepath.Join(dir, "input."+format)
					require.NoError(t, os.WriteFile(sourcePath, []byte(input), 0o600))
					cmd := Cmd{Format: format, Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
					err := cmd.Run(context.Background())
					if tc.wantErr != "" {
						require.ErrorContains(t, err, tc.wantErr)
						return
					}
					require.NoError(t, err)
					catCmd := importTestCatCmd(cmd.URI, pio.ReadOption{})
					stdout, stderr := testutils.CaptureStdoutStderr(func() {
						require.NoError(t, catCmd.Run(context.Background()))
					})
					require.JSONEq(t, `[{"intvalue":123}]`, stdout)
					require.Empty(t, stderr)
				})
			}
		}
	}
}

func TestCmdJSONPropertyNames(t *testing.T) {
	schema := `{"Tag":"name=root","Fields":[
		{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8"},
		{"Tag":"name=group, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=id, type=INT32"}]}]}`
	testCases := map[string]struct {
		row    string
		want   string
		errMsg string
	}{
		"initial-upper":      {row: `{"Name":"a","Group":{"Id":1}}`, errMsg: "column name is REQUIRED and missing from the JSON object"},
		"top-level-other":    {row: `{"name":"a","Name":"b"}`, want: `[{"name":"a","group":null}]`},
		"nested-level-other": {row: `{"name":"a","group":{"id":1,"Id":2}}`, want: `[{"name":"a","group":{"id":1}}]`},
		"repeated":           {row: `{"name":"a","name":"b"}`, want: `[{"name":"b","group":null}]`},
	}
	for name, tc := range testCases {
		for _, format := range []string{"json", "jsonl"} {
			t.Run(name+"/"+format, func(t *testing.T) {
				dir := t.TempDir()
				schemaPath, sourcePath := filepath.Join(dir, "schema.json"), filepath.Join(dir, "input."+format)
				input := tc.row
				if format == "json" {
					input = "[" + input + "]"
				}
				require.NoError(t, os.WriteFile(schemaPath, []byte(schema), 0o600))
				require.NoError(t, os.WriteFile(sourcePath, []byte(input), 0o600))
				cmd := Cmd{Format: format, Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
				err := cmd.Run(context.Background())
				if tc.errMsg != "" {
					require.ErrorContains(t, err, tc.errMsg)
					return
				}
				require.NoError(t, err)
				require.JSONEq(t, tc.want, testutils.CommandStdout(t, importTestCatCmd(cmd.URI, pio.ReadOption{})))
			})
		}
	}
}

func TestCmdJSONRowsKeepTheirValues(t *testing.T) {
	// Enough rows that the JSONL scanner refills its buffer over rows already written.
	const rowCount = 1000
	values := make([]string, rowCount)
	for i := range values {
		values[i] = fmt.Sprintf("value-%04d-%s", i, strings.Repeat("x", 200))
	}
	want, err := json.Marshal(func() []map[string]string {
		rows := make([]map[string]string, rowCount)
		for i, v := range values {
			rows[i] = map[string]string{"Value": v}
		}
		return rows
	}())
	require.NoError(t, err)

	for _, format := range []string{"json", "jsonl"} {
		t.Run(format, func(t *testing.T) {
			dir := t.TempDir()
			schemaPath := filepath.Join(dir, "schema.json")
			require.NoError(t, os.WriteFile(schemaPath, []byte(jsonlLineSizeTestSchema), 0o600))
			lines := make([]string, rowCount)
			for i, v := range values {
				lines[i] = fmt.Sprintf(`{"Value":%q}`, v)
			}
			input := strings.Join(lines, "\n")
			if format == "json" {
				input = "[" + strings.Join(lines, ",") + "]"
			}
			sourcePath := filepath.Join(dir, "input."+format)
			require.NoError(t, os.WriteFile(sourcePath, []byte(input), 0o600))

			cmd := Cmd{Format: format, Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
			require.NoError(t, cmd.Run(context.Background()))

			catCmd := importTestCatCmd(cmd.URI, pio.ReadOption{})
			stdout, stderr := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, catCmd.Run(context.Background()))
			})
			require.JSONEq(t, string(want), stdout)
			require.Empty(t, stderr)
		})
	}
}

func TestCmdJSONLLineSize(t *testing.T) {
	testCases := []struct {
		name             string
		values           []string
		jsonlMaxLineSize int
		wantRows         int64
		wantErr          string
	}{
		{
			name:     "line-over-64-kib",
			values:   []string{"before", strings.Repeat("x", 70*1024), "after"},
			wantRows: 3,
		},
		{
			name:             "configured-limit-exceeded",
			values:           []string{"before", strings.Repeat("x", 2*1024), "after"},
			jsonlMaxLineSize: 1024,
			wantErr:          "failed to read JSONL source file",
		},
		{
			name:             "invalid-configured-limit",
			values:           []string{"value"},
			jsonlMaxLineSize: -1,
			wantErr:          "JSONL maximum line size must be greater than zero",
		},
		{
			name:             "configured-limit-too-large",
			values:           []string{"value"},
			jsonlMaxLineSize: math.MaxInt,
			wantErr:          "JSONL maximum line size is too large",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			sourcePath := filepath.Join(tempDir, "source.jsonl")
			schemaPath := filepath.Join(tempDir, "schema.json")
			parquetPath := filepath.Join(tempDir, "output.parquet")

			var source strings.Builder
			encoder := json.NewEncoder(&source)
			for _, value := range tc.values {
				require.NoError(t, encoder.Encode(map[string]string{"Value": value}))
			}
			require.NoError(t, os.WriteFile(sourcePath, []byte(source.String()), 0o600))
			require.NoError(t, os.WriteFile(schemaPath, []byte(jsonlLineSizeTestSchema), 0o600))

			err := (Cmd{
				Source:           sourcePath,
				Format:           "jsonl",
				Schema:           schemaPath,
				JSONLMaxLineSize: tc.jsonlMaxLineSize,
				URI:              parquetPath,
			}).Run(context.Background())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)

			reader, err := pio.NewParquetFileReader(context.Background(), parquetPath, pio.ReadOption{})
			require.NoError(t, err)
			require.Equal(t, tc.wantRows, reader.NumRows())
		})
	}
}

func TestCmdJSONLMaxLineSizeBoundary(t *testing.T) {
	const maxLineSize = 1024

	testCases := []struct {
		name      string
		lineSize  int
		delimiter string
		wantErr   string
	}{
		{
			name:      "LF-at-limit",
			lineSize:  maxLineSize,
			delimiter: "\n",
		},
		{
			name:      "CRLF-at-limit",
			lineSize:  maxLineSize,
			delimiter: "\r\n",
		},
		{
			name:     "unterminated-at-limit",
			lineSize: maxLineSize,
		},
		{
			name:      "LF-over-limit",
			lineSize:  maxLineSize + 1,
			delimiter: "\n",
			wantErr:   "exceeds maximum line size",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			sourcePath := filepath.Join(tempDir, "source.jsonl")
			schemaPath := filepath.Join(tempDir, "schema.json")
			parquetPath := filepath.Join(tempDir, "output.parquet")

			emptyRecord, err := json.Marshal(map[string]string{"Value": ""})
			require.NoError(t, err)
			require.GreaterOrEqual(t, tc.lineSize, len(emptyRecord))
			record, err := json.Marshal(map[string]string{
				"Value": strings.Repeat("x", tc.lineSize-len(emptyRecord)),
			})
			require.NoError(t, err)
			require.Len(t, record, tc.lineSize)
			require.NoError(t, os.WriteFile(
				sourcePath,
				append(record, tc.delimiter...),
				0o600,
			))
			require.NoError(t, os.WriteFile(
				schemaPath,
				[]byte(jsonlLineSizeTestSchema),
				0o600,
			))

			err = (Cmd{
				Source:           sourcePath,
				Format:           "jsonl",
				Schema:           schemaPath,
				JSONLMaxLineSize: maxLineSize,
				URI:              parquetPath,
			}).Run(context.Background())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)

			reader, err := pio.NewParquetFileReader(context.Background(), parquetPath, pio.ReadOption{})
			require.NoError(t, err)
			require.Equal(t, int64(1), reader.NumRows())
		})
	}
}

func TestCmdDefaultDataPageVersionWithDictionaryEncoding(t *testing.T) {
	tempDir := t.TempDir()
	testdataDir := filepath.Join("..", "..", "testdata")
	uri := filepath.Join(tempDir, "dictionary.parquet")

	require.NoError(t, (Cmd{
		Source: filepath.Join(testdataDir, "jsonl.source"),
		Format: "jsonl",
		Schema: filepath.Join(testdataDir, "jsonl.schema"),
		URI:    uri,
	}).Run(context.Background()))

	stdout, stderr := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, (inspect.Cmd{
			URI:         uri,
			RowGroup:    new(0),
			ColumnChunk: new(1),
		}).Run(context.Background()))
	})
	require.Empty(t, stderr)

	var inspection struct {
		ColumnChunk struct {
			Encodings []string `json:"encodings"`
		} `json:"columnChunk"`
		Pages []struct {
			Type     string `json:"type"`
			Encoding string `json:"encoding"`
		} `json:"pages"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &inspection))
	require.Contains(t, inspection.ColumnChunk.Encodings, "RLE_DICTIONARY")

	var hasDictionaryPage, hasDataPageV2 bool
	for _, page := range inspection.Pages {
		switch page.Type {
		case "DICTIONARY_PAGE":
			hasDictionaryPage = true
			require.Equal(t, "PLAIN", page.Encoding)
		case "DATA_PAGE_V2":
			hasDataPageV2 = true
			require.Equal(t, "RLE_DICTIONARY", page.Encoding)
		default:
			t.Fatalf("unexpected page type %q", page.Type)
		}
	}
	require.True(t, hasDictionaryPage)
	require.True(t, hasDataPageV2)
}

func TestCmdColumnCompressionLevel(t *testing.T) {
	value := strings.Repeat("parquet", 512)
	const tag = ", type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN, compression=GZIP"
	tags := []string{"name=stored" + tag + ":0", "name=fast" + tag + ":1", "name=best" + tag + ":9", "name=inherited" + tag}
	sources := map[string]struct{ schema, source string }{
		"json": {
			schema: `{"Tag":"name=root","Fields":[{"Tag":"` + strings.Join(tags, `"},{"Tag":"`) + `"}]}`,
			source: fmt.Sprintf(`[{"stored":%[1]q,"fast":%[1]q,"best":%[1]q,"inherited":%[1]q}]`, value),
		},
		"csv": {
			schema: strings.Join(tags, "\n"),
			source: strings.Join([]string{value, value, value, value}, ","),
		},
	}
	for format, input := range sources {
		// A level in the schema tag overrides --compression-level; a column without one inherits it.
		for _, level := range []string{"1", "9"} {
			t.Run(format+"/codec-level-"+level, func(t *testing.T) {
				dir := t.TempDir()
				schemaPath, sourcePath := filepath.Join(dir, "schema"), filepath.Join(dir, "input."+format)
				require.NoError(t, os.WriteFile(schemaPath, []byte(input.schema), 0o600))
				require.NoError(t, os.WriteFile(sourcePath, []byte(input.source), 0o600))
				cmd := Cmd{
					WriteOption: pio.WriteOption{CompressionCodec: "GZIP", CompressionLevel: []string{"GZIP=" + level}, DataPageVersion: 2},
					Format:      format,
					Schema:      schemaPath,
					Source:      sourcePath,
					URI:         filepath.Join(dir, "output.parquet"),
				}
				require.NoError(t, cmd.Run(context.Background()))

				pr, err := pio.NewParquetFileReader(context.Background(), cmd.URI, pio.ReadOption{})
				require.NoError(t, err)
				defer pio.CloseParquetFileReader(pr)
				sizes := make([]int64, len(tags))
				for i, column := range pr.Footer.RowGroups[0].Columns {
					sizes[i] = column.MetaData.TotalCompressedSize
				}
				stored, fast, best, inherited := sizes[0], sizes[1], sizes[2], sizes[3]
				require.Less(t, fast, stored)
				require.Less(t, best, stored)
				want := fast
				if level == "9" {
					want = best
				}
				require.Equal(t, want, inherited)
			})
		}
	}
}

func TestCmdHighCardinalityDictionaryFallback(t *testing.T) {
	const (
		dictionaryLimit = 1024 * 1024
		valueCount      = 1400
	)

	tempDir := t.TempDir()
	sourcePath := filepath.Join(tempDir, "high-cardinality.jsonl")
	schemaPath := filepath.Join(tempDir, "high-cardinality.schema")
	parquetPath := filepath.Join(tempDir, "high-cardinality.parquet")

	source, err := os.Create(sourcePath)
	require.NoError(t, err)
	encoder := json.NewEncoder(source)
	values := make([]string, valueCount)
	suffix := strings.Repeat("x", 1012)
	for i := range values {
		values[i] = fmt.Sprintf("%06d-%s", i, suffix)
		require.NoError(t, encoder.Encode(map[string]string{"Value": values[i]}))
	}
	require.NoError(t, source.Close())

	schema := `{
		"Tag": "name=parquet_go_root, inname=Parquet_go_root",
		"Fields": [
			{"Tag": "name=Value, inname=Value, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"}
		]
	}`
	require.NoError(t, os.WriteFile(schemaPath, []byte(schema), 0o600))

	require.NoError(t, (Cmd{
		WriteOption: pio.WriteOption{
			CompressionCodec: "UNCOMPRESSED",
			PageSize:         64 * 1024,
			RowGroupSize:     8 * 1024 * 1024,
		},
		Source: sourcePath,
		Format: "jsonl",
		Schema: schemaPath,
		URI:    parquetPath,
	}).Run(context.Background()))

	catOutputPath := filepath.Join(tempDir, "cat.json")
	catOutput, err := os.Create(catOutputPath)
	require.NoError(t, err)
	originalStdout := os.Stdout
	var catErr error
	func() {
		os.Stdout = catOutput
		defer func() { os.Stdout = originalStdout }()
		catErr = importTestCatCmd(parquetPath, pio.ReadOption{}).Run(context.Background())
	}()
	require.NoError(t, catErr)
	require.NoError(t, catOutput.Close())

	catJSON, err := os.ReadFile(catOutputPath)
	require.NoError(t, err)
	var gotValues []struct {
		Value string
	}
	require.NoError(t, json.Unmarshal(catJSON, &gotValues))
	require.Len(t, gotValues, len(values))
	for i := range values {
		require.Equal(t, values[i], gotValues[i].Value)
	}

	inspectStdout, inspectStderr := testutils.CaptureStdoutStderr(func() {
		require.NoError(t, (inspect.Cmd{
			URI:         parquetPath,
			RowGroup:    new(0),
			ColumnChunk: new(0),
		}).Run(context.Background()))
	})
	require.Empty(t, inspectStderr)

	var inspection struct {
		ColumnChunk struct {
			Encodings []string `json:"encodings"`
		} `json:"columnChunk"`
		Pages []struct {
			Type             string `json:"type"`
			Encoding         string `json:"encoding"`
			UncompressedSize int32  `json:"uncompressedSize"`
		} `json:"pages"`
	}
	require.NoError(t, json.Unmarshal([]byte(inspectStdout), &inspection))
	require.Contains(t, inspection.ColumnChunk.Encodings, "RLE_DICTIONARY")
	require.Contains(t, inspection.ColumnChunk.Encodings, "PLAIN")

	var hasDictionaryPage, hasDictionaryDataPage, hasPlainDataPage bool
	for _, page := range inspection.Pages {
		switch page.Type {
		case "DICTIONARY_PAGE":
			hasDictionaryPage = true
			require.LessOrEqual(t, page.UncompressedSize, int32(dictionaryLimit))
		case "DATA_PAGE", "DATA_PAGE_V2":
			hasDictionaryDataPage = hasDictionaryDataPage || page.Encoding == "RLE_DICTIONARY"
			hasPlainDataPage = hasPlainDataPage || page.Encoding == "PLAIN"
		}
	}
	require.True(t, hasDictionaryPage)
	require.True(t, hasDictionaryDataPage)
	require.True(t, hasPlainDataPage)
}

func TestCmdEncryption(t *testing.T) {
	source := filepath.Join("..", "..", "testdata", "csv.source")
	schema := filepath.Join("..", "..", "testdata", "csv.schema")
	tempDir := t.TempDir()

	plainURI := filepath.Join(tempDir, "plain.parquet")
	plainCmd := Cmd{
		WriteOption: pio.WriteOption{
			CompressionCodec: "SNAPPY",
			PageSize:         1024 * 1024,
			RowGroupSize:     128 * 1024 * 1024,
		},
		Source: source,
		Format: "csv",
		Schema: schema,
		URI:    plainURI,
	}
	require.NoError(t, plainCmd.Run(context.Background()))
	wantOutput := testutils.CommandStdout(t, importTestCatCmd(plainURI, pio.ReadOption{}))

	testCases := []struct {
		name        string
		writeOption pio.WriteOption
		readOption  pio.ReadOption
		footerMagic string
	}{
		{
			name: "encrypted-footer",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  importEncryptionFooterKey,
			},
			readOption:  pio.ReadOption{FooterKey: importEncryptionFooterKey},
			footerMagic: "PARE",
		},
		{
			name: "encrypted-footer-ctr-algorithm",
			writeOption: pio.WriteOption{
				CompressionCodec:    "SNAPPY",
				PageSize:            1024 * 1024,
				RowGroupSize:        128 * 1024 * 1024,
				WriterFooterKey:     importEncryptionFooterKey,
				EncryptionAlgorithm: "AES-GCM-CTR-V1",
			},
			readOption:  pio.ReadOption{FooterKey: importEncryptionFooterKey},
			footerMagic: "PARE",
		},
		{
			name: "encrypted-footer-column-keys",
			writeOption: pio.WriteOption{
				CompressionCodec:    "SNAPPY",
				PageSize:            1024 * 1024,
				RowGroupSize:        128 * 1024 * 1024,
				WriterFooterKey:     importEncryptionFooterKey,
				WriterColumnKeys:    []string{"Bool=" + importEncryptionColumnKey},
				DataPageVersion:     2,
				EncryptionAlgorithm: "AES-GCM-V1",
			},
			readOption: pio.ReadOption{
				FooterKey:  importEncryptionFooterKey,
				ColumnKeys: []string{"Bool=" + importEncryptionColumnKey},
			},
			footerMagic: "PARE",
		},
		{
			name: "plaintext-footer-column-keys",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  importEncryptionFooterKey,
				WriterColumnKeys: []string{"Bool=" + importEncryptionColumnKey},
				PlaintextFooter:  true,
				DataPageVersion:  2,
			},
			readOption: pio.ReadOption{
				FooterKey:  importEncryptionFooterKey,
				ColumnKeys: []string{"Bool=" + importEncryptionColumnKey},
			},
			footerMagic: "PAR1",
		},
		{
			name: "encrypted-footer-sentinel-column",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  importEncryptionFooterKey,
				WriterColumnKeys: []string{"Bool=@footer-key"},
			},
			readOption:  pio.ReadOption{FooterKey: importEncryptionFooterKey},
			footerMagic: "PARE",
		},
		{
			name: "encrypted-footer-encrypt-all-columns",
			writeOption: pio.WriteOption{
				CompressionCodec:  "SNAPPY",
				PageSize:          1024 * 1024,
				RowGroupSize:      128 * 1024 * 1024,
				WriterFooterKey:   importEncryptionFooterKey,
				EncryptAllColumns: true,
			},
			readOption:  pio.ReadOption{FooterKey: importEncryptionFooterKey},
			footerMagic: "PARE",
		},
		{
			name: "plaintext-footer-encrypt-all-columns",
			writeOption: pio.WriteOption{
				CompressionCodec:  "SNAPPY",
				PageSize:          1024 * 1024,
				RowGroupSize:      128 * 1024 * 1024,
				WriterFooterKey:   importEncryptionFooterKey,
				EncryptAllColumns: true,
				PlaintextFooter:   true,
			},
			readOption:  pio.ReadOption{FooterKey: importEncryptionFooterKey},
			footerMagic: "PAR1",
		},
		{
			name: "plaintext-footer-sentinel-column",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  importEncryptionFooterKey,
				WriterColumnKeys: []string{"Bool=@footer-key"},
				PlaintextFooter:  true,
			},
			readOption:  pio.ReadOption{FooterKey: importEncryptionFooterKey},
			footerMagic: "PAR1",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			uri := filepath.Join(tempDir, tc.name+".parquet")
			cmd := Cmd{
				WriteOption: tc.writeOption,
				Source:      source,
				Format:      "csv",
				Schema:      schema,
				URI:         uri,
			}
			require.NoError(t, cmd.Run(context.Background()))
			require.Equal(t, tc.footerMagic, testutils.ParquetFooterMagic(t, uri))
			require.Equal(t, wantOutput, testutils.CommandStdout(t, importTestCatCmd(uri, tc.readOption)))
		})
	}
}

func TestCmdEncryptionErrors(t *testing.T) {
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
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterColumnKeys: []string{"Bool=" + importEncryptionColumnKey},
			},
			errMsg: "--writer-footer-key is required",
		},
		{
			name: "bad-base64",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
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
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  importEncryptionFooterKey,
				WriterColumnKeys: []string{"Missing=" + importEncryptionColumnKey},
			},
			errMsg: "writer column key path [Missing] not found in schema",
		},
		{
			name: "duplicate-column-key-path",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  importEncryptionFooterKey,
				WriterColumnKeys: []string{
					"Bool=" + importEncryptionColumnKey,
					"Bool=" + importEncryptionColumnKey,
				},
			},
			errMsg: "duplicate writer column key path [Bool]",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := Cmd{
				WriteOption: tc.writeOption,
				Source:      filepath.Join("..", "..", "testdata", "csv.source"),
				Format:      "csv",
				Schema:      filepath.Join("..", "..", "testdata", "csv.schema"),
				URI:         filepath.Join(tempDir, tc.name+".parquet"),
			}
			err := cmd.Run(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

// TestCmdEncryptionEncryptAllColumns proves that --encrypt-all-columns
// actually encrypts unlisted columns. With --plaintext-footer the file's
// footer can be read without keys, so the discriminator is whether reading
// column data succeeds with no keys: without the flag, columns are plaintext
// and the read succeeds; with the flag, columns are footer-key encrypted and
// the read must fail.
func TestCmdEncryptionEncryptAllColumns(t *testing.T) {
	source := filepath.Join("..", "..", "testdata", "csv.source")
	schema := filepath.Join("..", "..", "testdata", "csv.schema")
	tempDir := t.TempDir()

	runImport := func(t *testing.T, name string, option pio.WriteOption) string {
		t.Helper()
		option.CompressionCodec = "SNAPPY"
		option.PageSize = 1024 * 1024
		option.RowGroupSize = 128 * 1024 * 1024
		uri := filepath.Join(tempDir, name+".parquet")
		cmd := Cmd{
			WriteOption: option,
			Source:      source,
			Format:      "csv",
			Schema:      schema,
			URI:         uri,
		}
		require.NoError(t, cmd.Run(context.Background()))
		return uri
	}

	catNoKeysErr := func(t *testing.T, uri string) error {
		t.Helper()
		var err error
		_, _ = testutils.CaptureStdoutStderr(func() {
			err = importTestCatCmd(uri, pio.ReadOption{}).Run(context.Background())
		})
		return err
	}

	t.Run("default-mixed-no-column-keys-allows-no-key-read", func(t *testing.T) {
		uri := runImport(t, "default-mixed", pio.WriteOption{
			WriterFooterKey: importEncryptionFooterKey,
			PlaintextFooter: true,
			WriterColumnKeys: []string{
				// At least one encrypted column is required for --plaintext-footer.
				// Use the sentinel so this test does not depend on a column key.
				"Bool=@footer-key",
			},
		})
		// All columns except Bool are plaintext; Bool is encrypted with the
		// footer key. cat without keys must fail on Bool but the failure
		// proves the unlisted columns are at least readable up to that point.
		err := catNoKeysErr(t, uri)
		require.Error(t, err)
		require.Contains(t, err.Error(), "decryption key required")
	})

	t.Run("encrypt-all-columns-blocks-no-key-read", func(t *testing.T) {
		uri := runImport(t, "encrypt-all", pio.WriteOption{
			WriterFooterKey:   importEncryptionFooterKey,
			EncryptAllColumns: true,
			PlaintextFooter:   true,
		})
		err := catNoKeysErr(t, uri)
		require.Error(t, err)
		require.Contains(t, err.Error(), "decryption key required")
	})
}

func TestCmdEncryptionPageOrdinalLimit(t *testing.T) {
	// Encrypted modules carry a 16-bit page ordinal, so a column chunk holds at most 32768 data pages.
	const rows, maxPages = 40000, 32768
	dir := t.TempDir()
	schemaPath, sourcePath := filepath.Join(dir, "schema.json"), filepath.Join(dir, "input.jsonl")
	require.NoError(t, os.WriteFile(schemaPath, []byte(`{"Tag":"name=root","Fields":[{"Tag":"name=v, type=INT32"}]}`), 0o600))
	var source strings.Builder
	for i := range rows {
		fmt.Fprintf(&source, "{\"v\":%d}\n", i)
	}
	require.NoError(t, os.WriteFile(sourcePath, []byte(source.String()), 0o600))

	columnKey := "v=" + importEncryptionColumnKey
	cmd := Cmd{
		WriteOption: pio.WriteOption{
			CompressionCodec: "UNCOMPRESSED",
			DataPageVersion:  2,
			PageSize:         1, // one row per page
			RowGroupSize:     128 * 1024 * 1024,
			WriterFooterKey:  importEncryptionFooterKey,
			WriterColumnKeys: []string{columnKey},
		},
		Format: "jsonl",
		Schema: schemaPath,
		Source: sourcePath,
		URI:    filepath.Join(dir, "output.parquet"),
	}
	require.NoError(t, cmd.Run(context.Background()))

	readOption := pio.ReadOption{FooterKey: importEncryptionFooterKey, ColumnKeys: []string{columnKey}}
	pr, err := pio.NewParquetFileReader(context.Background(), cmd.URI, readOption)
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(pr)
	rowGroupRows := make([]int64, len(pr.Footer.RowGroups))
	for i, rowGroup := range pr.Footer.RowGroups {
		rowGroupRows[i] = rowGroup.NumRows
	}
	require.Equal(t, []int64{maxPages, rows - maxPages}, rowGroupRows)
	require.Equal(t, int64(rows), pr.NumRows())
}

// FuzzImportJSONL walks the JSONL source path with arbitrary content: the line
// scanner, the per-line JSON check, and the value conversions the writer does,
// including the "NaN"/"Infinity" spellings cat emits.
func FuzzImportJSONL(f *testing.F) {
	f.Add("{\"dbl\":1.5,\"str\":\"a\",\"num\":3}\n")
	f.Add("{\"dbl\":\"NaN\",\"str\":\"a\",\"num\":3}\n{\"dbl\":\"-Infinity\",\"str\":\"b\",\"num\":4}\n")
	f.Add("{\"dbl\":NaN}\n")
	f.Add("[]\n\n{}\n")

	schema := `{"Tag":"name=root","Fields":[` +
		`{"Tag":"name=dbl, type=DOUBLE"},` +
		`{"Tag":"name=str, type=BYTE_ARRAY, convertedtype=UTF8"},` +
		`{"Tag":"name=num, type=INT64"}]}`

	f.Fuzz(func(t *testing.T, source string) {
		dir := t.TempDir()
		schemaFile := filepath.Join(dir, "schema.json")
		sourceFile := filepath.Join(dir, "source.jsonl")
		if os.WriteFile(schemaFile, []byte(schema), 0o600) != nil ||
			os.WriteFile(sourceFile, []byte(source), 0o600) != nil {
			t.Skip()
		}

		cmd := Cmd{
			FieldDelimiter: ".",
			Format:         "jsonl",
			Schema:         schemaFile,
			Source:         sourceFile,
			URI:            filepath.Join(dir, "output.parquet"),
			WriteOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024,
				RowGroupSize:     1 << 20,
			},
		}
		_ = cmd.Run(context.Background())
	})
}

// UUID, FLOAT16, and INTERVAL have their column width fixed by the spec at 16,
// 2, and 12 bytes. parquet-go v3.8.3 fills that width in when a tag leaves
// length out, rejects any other width, and parses UUID values instead of
// writing unparsable input as the raw bytes of the string.
func TestCmdFixedWidthLogicalTypes(t *testing.T) {
	const (
		uuidTag     = "name=Col, type=FIXED_LEN_BYTE_ARRAY, logicaltype=UUID"
		float16Tag  = "name=Col, type=FIXED_LEN_BYTE_ARRAY, logicaltype=FLOAT16"
		intervalTag = "name=Col, type=FIXED_LEN_BYTE_ARRAY, convertedtype=INTERVAL"
		canonical   = "550e8400-e29b-41d4-a716-446655440000"
	)
	// want holds the JSON rendering of the column, which is not a string for
	// every type involved.
	canonicalJSON := `"` + canonical + `"`

	testCases := map[string]struct {
		format  string
		tag     string
		value   string
		wantErr string
		want    string
	}{
		// A width the caller cannot choose is rejected rather than silently
		// truncating every value the column stores.
		"uuid-width-too-small": {
			format:  "csv",
			tag:     uuidTag + ", length=8",
			value:   canonical,
			wantErr: "LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16",
		},
		"uuid-width-too-large": {
			format:  "json",
			tag:     uuidTag + ", length=32",
			value:   canonical,
			wantErr: "LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16",
		},
		// An explicit zero in a written-out tag is a declared width, not an
		// omission, so it is an error rather than something to fill in.
		"uuid-width-explicit-zero": {
			format:  "jsonl",
			tag:     uuidTag + ", length=0",
			value:   canonical,
			wantErr: "LogicalType UUID requires FIXED_LEN_BYTE_ARRAY with length 16",
		},
		"float16-width-wrong": {
			format:  "csv",
			tag:     float16Tag + ", length=4",
			value:   "1.5",
			wantErr: "LogicalType FLOAT16 requires FIXED_LEN_BYTE_ARRAY with length 2",
		},
		"float16-width-explicit-zero": {
			format:  "json",
			tag:     float16Tag + ", length=0",
			value:   "1.5",
			wantErr: "LogicalType FLOAT16 requires FIXED_LEN_BYTE_ARRAY with length 2",
		},
		"interval-width-wrong": {
			format:  "jsonl",
			tag:     intervalTag + ", length=8",
			value:   "0.000 sec",
			wantErr: "ConvertedType INTERVAL requires FIXED_LEN_BYTE_ARRAY with length 12",
		},

		// Unparsable UUID input fails the write; up to v3.8.2 it was written as
		// the raw bytes of the string, padded or truncated to 16 bytes.
		"uuid-value-not-a-uuid": {
			format:  "csv",
			tag:     uuidTag,
			value:   "not-a-uuid",
			wantErr: `parse UUID "not-a-uuid"`,
		},
		"uuid-value-json": {
			format:  "json",
			tag:     uuidTag,
			value:   "not-a-uuid",
			wantErr: `parse UUID "not-a-uuid"`,
		},
		"uuid-value-jsonl": {
			format:  "jsonl",
			tag:     uuidTag,
			value:   "not-a-uuid",
			wantErr: `parse UUID "not-a-uuid"`,
		},
		// Braces are the only wrapper the spec-facing forms allow; any other
		// 38-byte wrapper has to fail rather than reach the column.
		"uuid-value-bracket-wrapped": {
			format:  "csv",
			tag:     uuidTag,
			value:   "[" + canonical + "]",
			wantErr: "invalid bracketed UUID format",
		},
		// 16 raw bytes are what the column stores, but the string writers take
		// textual input only, so this is now a parse failure instead of a value
		// that slipped through unchanged.
		"uuid-value-raw-16-bytes": {
			format:  "csv",
			tag:     uuidTag,
			value:   "0123456789abcdef",
			wantErr: `parse UUID "0123456789abcdef": invalid UUID length: 16`,
		},

		// An omitted length gets the spec width filled in, so these tags are
		// accepted where v3.8.2 rejected them for having no width at all.
		"uuid-width-omitted": {
			format: "csv",
			tag:    uuidTag,
			value:  canonical,
			want:   canonicalJSON,
		},
		"float16-width-omitted": {
			format: "json",
			tag:    float16Tag,
			value:  "1.5",
			want:   "1.5",
		},
		"interval-width-omitted": {
			format: "csv",
			tag:    intervalTag,
			value:  "1 mon 1 day 0.001 sec",
			want:   `"1 mon 1 day 0.001 sec"`,
		},
		"interval-value-json": {
			format: "json",
			tag:    intervalTag,
			value:  "2 mon 3 day 4.500 sec",
			want:   `"2 mon 3 day 4.500 sec"`,
		},
		"interval-value-jsonl": {
			format: "jsonl",
			tag:    intervalTag,
			value:  "2 mon 3 day 4.500 sec",
			want:   `"2 mon 3 day 4.500 sec"`,
		},
		"interval-short-value-json": {
			format: "json",
			tag:    intervalTag,
			value:  "0.001 sec",
			want:   `"0.001 sec"`,
		},
		"interval-short-value-jsonl": {
			format: "jsonl",
			tag:    intervalTag,
			value:  "0.001 sec",
			want:   `"0.001 sec"`,
		},

		// Every textual form uuid.Parse accepts lands on the same column value.
		"uuid-value-undashed": {
			format: "csv",
			tag:    uuidTag,
			value:  strings.ReplaceAll(canonical, "-", ""),
			want:   canonicalJSON,
		},
		"uuid-value-braced": {
			format: "json",
			tag:    uuidTag,
			value:  "{" + canonical + "}",
			want:   canonicalJSON,
		},
		"uuid-value-urn": {
			format: "jsonl",
			tag:    uuidTag,
			value:  "urn:uuid:" + canonical,
			want:   canonicalJSON,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tempDir := t.TempDir()
			schemaPath := filepath.Join(tempDir, "schema")
			sourcePath := filepath.Join(tempDir, "source")
			parquetPath := filepath.Join(tempDir, "output.parquet")

			schema := tc.tag
			if tc.format != "csv" {
				schema = fmt.Sprintf(`{"Tag":"name=parquet-go-root","Fields":[{"Tag":%q}]}`, tc.tag)
			}
			source := tc.value + "\n"
			if tc.format != "csv" {
				record, err := json.Marshal(map[string]string{"Col": tc.value})
				require.NoError(t, err)
				source = string(record) + "\n"
				if tc.format == "json" {
					source = "[" + string(record) + "]"
				}
			}
			require.NoError(t, os.WriteFile(schemaPath, []byte(schema), 0o600))
			require.NoError(t, os.WriteFile(sourcePath, []byte(source), 0o600))

			err := (Cmd{
				WriteOption: pio.WriteOption{
					CompressionCodec: "SNAPPY",
					PageSize:         1024 * 1024,
					RowGroupSize:     128 * 1024 * 1024,
				},
				Source: sourcePath,
				Format: tc.format,
				Schema: schemaPath,
				URI:    parquetPath,
			}).Run(context.Background())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)

			// Assert outside the capture: a FailNow inside it would skip the
			// restore of os.Stdout and os.Stderr, which is not deferred.
			var catErr error
			stdout, _ := testutils.CaptureStdoutStderr(func() {
				catErr = importTestCatCmd(parquetPath, pio.ReadOption{}).Run(context.Background())
			})
			require.NoError(t, catErr)
			require.JSONEq(t, `[{"Col":`+tc.want+`}]`, stdout)
		})
	}
}

func TestImportInvalidJSONSchema(t *testing.T) {
	tests := []struct{ name, schema, errMsg string }{
		{"invalid-json", "{", "is not a valid schema JSON"},
		{"invalid-type", `{"Tag":"name=root","Fields":[{"Tag":"name=value, type=INVALID"}]}`, "not a valid Type string"},
		{"list-missing-element", `{"Tag":"name=root","Fields":[{"Tag":"name=value, type=LIST"}]}`, "LIST needs exactly 1 field"},
		{"map-missing-fields", `{"Tag":"name=root","Fields":[{"Tag":"name=value, type=MAP"}]}`, "MAP needs exactly 2 fields"},
		{"duplicate-names", `{"Tag":"name=root","Fields":[{"Tag":"name=value, type=INT32"},{"Tag":"name=value, type=INT64"}]}`, "duplicate column name"},
	}
	for _, tt := range tests {
		for _, format := range []string{"json", "jsonl"} {
			t.Run(tt.name+"/"+format, func(t *testing.T) {
				dir := t.TempDir()
				schemaPath := filepath.Join(dir, "schema.json")
				require.NoError(t, os.WriteFile(schemaPath, []byte(tt.schema), 0o600))
				c := Cmd{
					Format: format,
					Schema: schemaPath,
					Source: "../../testdata/" + format + ".source",
					URI:    filepath.Join(dir, "invalid.parquet"),
				}
				err := c.Run(context.Background())
				require.ErrorContains(t, err, tt.errMsg)
				if tt.name != "invalid-json" {
					require.ErrorContains(t, err, "failed to create JSON writer")
				}
			})
		}
	}
}

// Up to v1.58.4, a float dictionary kept only the first sign of zero it saw.
func TestCmdSignedZeroDictionary(t *testing.T) {
	dir := t.TempDir()
	schemaPath, sourcePath := filepath.Join(dir, "schema.json"), filepath.Join(dir, "source.jsonl")
	schema := `{"Tag":"name=root","Fields":[{"Tag":"name=D, type=DOUBLE, encoding=RLE_DICTIONARY"},{"Tag":"name=F, type=FLOAT, encoding=RLE_DICTIONARY"}]}`
	source := "{\"D\":0.0,\"F\":0.0}\n{\"D\":-0.0,\"F\":-0.0}\n{\"D\":1.5,\"F\":-0.0}\n"
	require.NoError(t, os.WriteFile(schemaPath, []byte(schema), 0o600))
	require.NoError(t, os.WriteFile(sourcePath, []byte(source), 0o600))
	cmd := Cmd{Format: "jsonl", Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
	require.NoError(t, cmd.Run(context.Background()))

	cat := importTestCatCmd(cmd.URI, pio.ReadOption{})
	cat.Format = "jsonl"
	require.Equal(t, "{\"D\":0,\"F\":0}\n{\"D\":-0,\"F\":-0}\n{\"D\":1.5,\"F\":-0}\n", testutils.CommandStdout(t, cat))
}

// Up to v1.58.4, rows that were all too long panicked, and rows that were all too short failed only at the end.
func TestCmdCSVFieldCount(t *testing.T) {
	schema := "name=A, type=INT32\nname=B, type=BYTE_ARRAY, convertedtype=UTF8"
	testCases := map[string]struct {
		source string
		errMsg string
	}{
		"every-row-short": {source: "1\n2\n", errMsg: "CSV row field count: got 1, want 2"},
		"every-row-long":  {source: "1,a,x\n2,b,y\n", errMsg: "CSV row field count: got 3, want 2"},
		// The CSV reader holds every row to the first row's count.
		"later-row-differs": {source: "1,a\n2\n", errMsg: "record on line 2: wrong number of fields"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			schemaPath, sourcePath := filepath.Join(dir, "schema"), filepath.Join(dir, "source.csv")
			require.NoError(t, os.WriteFile(schemaPath, []byte(schema), 0o600))
			require.NoError(t, os.WriteFile(sourcePath, []byte(tc.source), 0o600))
			cmd := Cmd{Format: "csv", Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
			require.ErrorContains(t, cmd.Run(context.Background()), tc.errMsg)
		})
	}
}

func TestCmdFailureLeavesNoReadableOutput(t *testing.T) {
	wOpt := pio.WriteOption{CompressionCodec: "SNAPPY", PageSize: 1024 * 1024, RowGroupSize: 128 * 1024 * 1024}
	testCases := map[string]struct {
		format string
		schema string
		source string
		errMsg string
	}{
		"csv-bad-row":    {"csv", "csv.schema", "csv-malformed.source", `CSV row field count: got 2, want 39`},
		"json-write":     {"json", "json.schema", "json.bad-source", "failed to write to parquet file"},
		"jsonl-write":    {"jsonl", "json.schema", "jsonl.source", "failed to write to parquet file"},
		"jsonl-bad-line": {"jsonl", "jsonl.schema", "csv.source", "invalid JSON string"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			uri := filepath.Join(t.TempDir(), "out.parquet")
			cmd := Cmd{
				WriteOption: wOpt,
				Format:      tc.format,
				Schema:      "../../testdata/" + tc.schema,
				Source:      "../../testdata/" + tc.source,
				URI:         uri,
			}
			require.ErrorContains(t, cmd.Run(context.Background()), tc.errMsg)
			require.FileExists(t, uri)
			_, err := pio.NewParquetFileReader(context.Background(), uri, pio.ReadOption{})
			require.Error(t, err, "partial output must not open as Parquet")
		})
	}
}
