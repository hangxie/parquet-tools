package split

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/cat"
	"github.com/hangxie/parquet-tools/cmd/internal/testutils"

	pio "github.com/hangxie/parquet-tools/io"
)

func TestCmd(t *testing.T) {
	rOpt := pio.ReadOption{}
	tw := trunkWriter{}
	testCases := map[string]struct {
		cmd    Cmd
		result map[string]int64
		errMsg string
	}{
		// error cases
		"field-delimiter": {
			cmd:    Cmd{FieldDelimiter: "::", ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "", ReadPageSize: 1000, RecordCount: 10, URI: "dummy", current: tw},
			errMsg: "field delimiter must be a single character",
		},
		"page-size": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "", ReadPageSize: 0, RecordCount: 0, URI: "dummy", current: tw},
			errMsg: "invalid read page size",
		},
		"no-count": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "", ReadPageSize: 1000, RecordCount: 0, URI: "dummy", current: tw},
			errMsg: "needs either --file-count or --record-count",
		},
		"name-format": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "ut-%%parquet", ReadPageSize: 1000, RecordCount: 10, URI: "", current: tw},
			errMsg: "lack of useable verb",
		},
		"source-file": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "%d", ReadPageSize: 1000, RecordCount: 10, URI: "does/not/exist", current: tw},
			errMsg: "failed to open",
		},
		"source-unknown-physical-type": {
			cmd:    Cmd{ReadOption: rOpt, NameFormat: "%d", ReadPageSize: 1000, RecordCount: 10, URI: "../../testdata/PARQUET-1481.parquet", current: tw},
			errMsg: "unknown physical type",
		},
		"int96": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: true, FileCount: 0, NameFormat: "%d", ReadPageSize: 1000, RecordCount: 10, URI: "../../testdata/all-types.parquet", current: tw},
			errMsg: "has type INT96 which is not supported",
		},
		"target-file": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "dummy://%d.parquet", ReadPageSize: 1000, RecordCount: 2, URI: "../../testdata/good.parquet", current: tw},
			errMsg: "unknown location scheme",
		},
		"first-write": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "s3://target/%d.parquet", ReadPageSize: 1000, RecordCount: 1, URI: "../../testdata/good.parquet", current: tw},
			errMsg: "failed to close",
		},
		"last-write": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "s3://target/%d.parquet", ReadPageSize: 1000, RecordCount: 3, URI: "../../testdata/good.parquet", current: tw},
			errMsg: "failed to close",
		},
		// good cases - URI will be prefixed with "../../testdata/"
		"record-count": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 2, URI: "all-types.parquet", current: trunkWriter{}},
			result: map[string]int64{"ut-0.parquet": 2, "ut-1.parquet": 2, "ut-2.parquet": 1},
		},
		"file-count": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 2, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 0, URI: "all-types.parquet", current: trunkWriter{}},
			result: map[string]int64{"ut-0.parquet": 3, "ut-1.parquet": 2},
		},
		// 3 rows / 2 files: base=1, remainder=1 so the padding is against
		// FileCount, not RecordCount (3%1==0 would wrongly yield 3 files).
		"file-count-padding": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 2, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 0, URI: "good.parquet", current: trunkWriter{}},
			result: map[string]int64{"ut-0.parquet": 2, "ut-1.parquet": 1},
		},
		// 5 rows / 3 files: base=1, remainder=2, i.e. numRows%FileCount >= numRows/FileCount.
		"file-count-remainder-ge-base": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 3, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 0, URI: "all-types.parquet", current: trunkWriter{}},
			result: map[string]int64{"ut-0.parquet": 2, "ut-1.parquet": 2, "ut-2.parquet": 1},
		},
		"file-count-exceeds-rows": {
			cmd: Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 7, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 0, URI: "all-types.parquet", current: trunkWriter{}},
			result: map[string]int64{
				"ut-0.parquet": 1,
				"ut-1.parquet": 1,
				"ut-2.parquet": 1,
				"ut-3.parquet": 1,
				"ut-4.parquet": 1,
				"ut-5.parquet": 0,
				"ut-6.parquet": 0,
			},
		},
		"one-result-record-count": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 20, URI: "all-types.parquet", current: trunkWriter{}},
			result: map[string]int64{"ut-0.parquet": 5},
		},
		"one-result-filecount": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 1, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 0, URI: "all-types.parquet", current: trunkWriter{}},
			result: map[string]int64{"ut-0.parquet": 5},
		},
		"empty-record-count": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 3, URI: "empty.parquet", current: trunkWriter{}},
			result: map[string]int64{},
		},
		"zero-column-record-count": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 0, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 2, URI: "zero-column.parquet", current: trunkWriter{}},
			result: map[string]int64{"ut-0.parquet": 2, "ut-1.parquet": 1},
		},
		"empty-file-count": {
			cmd:    Cmd{ReadOption: rOpt, FailOnInt96: false, FileCount: 3, NameFormat: "ut-%d.parquet", ReadPageSize: 1000, RecordCount: 0, URI: "empty.parquet", current: trunkWriter{}},
			result: map[string]int64{"ut-0.parquet": 0, "ut-1.parquet": 0, "ut-2.parquet": 0},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cmd := tc.cmd
			if tc.errMsg != "" {
				err := cmd.Run(context.Background())
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				t.Parallel()
				tempDir := t.TempDir()
				cmd.URI = filepath.Join("../../testdata", cmd.URI)
				cmd.NameFormat = filepath.Join(tempDir, cmd.NameFormat)
				err := cmd.Run(context.Background())
				require.NoError(t, err)
				files, _ := os.ReadDir(tempDir)
				require.Equal(t, len(files), len(tc.result))

				for _, file := range files {
					rowCount, ok := tc.result[file.Name()]
					require.True(t, ok)
					reader, err := pio.NewParquetFileReader(context.Background(), filepath.Join(tempDir, file.Name()), rOpt)
					require.NoError(t, err)
					require.NotNil(t, reader)
					require.Equal(t, reader.NumRows(), rowCount)
					_ = reader.PFile.Close()

					require.True(t, testutils.HasSameSchema(cmd.URI, filepath.Join(tempDir, file.Name())))
					require.Empty(t, testutils.ChunkPathMismatches(t, filepath.Join(tempDir, file.Name())))
				}
			}
		})
	}

	t.Run("optional-fields", func(t *testing.T) {
		tempDir := t.TempDir()
		splitCmd := Cmd{
			ReadOption:   pio.ReadOption{},
			ReadPageSize: 11000,
			URI:          "../../testdata/optional-fields.parquet",
			FileCount:    1,
			NameFormat:   filepath.Join(tempDir, "ut-%d.parquet"),
		}

		err := splitCmd.Run(context.Background())
		require.NoError(t, err)
		files, _ := os.ReadDir(tempDir)
		require.Equal(t, 1, len(files))

		catCmd := cat.Cmd{
			ReadOption:   pio.ReadOption{},
			ReadPageSize: 1000,
			SampleRatio:  1.0,
			Format:       "json",
			URI:          filepath.Join(tempDir, files[0].Name()),
		}
		stdout, _ := testutils.CaptureStdoutStderr(func() {
			require.NoError(t, catCmd.Run(context.Background()))
		})
		require.Equal(t, testutils.LoadExpected(t, "../../testdata/golden/split-optional-fields-json.json"), stdout)
	})

	// Splitting rewrites every row, so the non-finite values have to come back
	// unchanged once the trunks are read in order.
	t.Run("non-finite", func(t *testing.T) {
		tempDir := t.TempDir()
		splitCmd := Cmd{
			ReadOption:   pio.ReadOption{},
			ReadPageSize: 1000,
			URI:          "../../testdata/non-finite.parquet",
			RecordCount:  2,
			NameFormat:   filepath.Join(tempDir, "ut-%d.parquet"),
		}
		require.NoError(t, splitCmd.Run(context.Background()))

		files, err := os.ReadDir(tempDir)
		require.NoError(t, err)
		require.Equal(t, 2, len(files))

		var merged string
		for _, file := range files {
			catCmd := cat.Cmd{
				ReadOption:   pio.ReadOption{},
				ReadPageSize: 1000,
				SampleRatio:  1.0,
				Format:       "jsonl",
				URI:          filepath.Join(tempDir, file.Name()),
			}
			stdout, _ := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, catCmd.Run(context.Background()))
			})
			merged += stdout
		}

		require.Equal(t, testutils.LoadExpected(t, "../../testdata/golden/cat-non-finite.jsonl"), merged)
	})

	// Both sources hold good.parquet's rows. Their second row's chunks store a corrupt path in one and
	// swapped paths in the other, which a reader matching chunks by stored path fails on or swaps.
	t.Run("column-paths", func(t *testing.T) {
		for _, source := range []string{"corrupt-column-path.parquet", "swapped-column-paths.parquet"} {
			t.Run(source, func(t *testing.T) {
				tempDir := t.TempDir()
				splitCmd := Cmd{
					ReadOption:   pio.ReadOption{},
					ReadPageSize: 1000,
					URI:          filepath.Join("../../testdata", source),
					RecordCount:  1,
					NameFormat:   filepath.Join(tempDir, "ut-%d.parquet"),
				}
				require.NoError(t, splitCmd.Run(context.Background()))

				files, err := os.ReadDir(tempDir)
				require.NoError(t, err)
				require.Len(t, files, 3)

				var rows string
				for _, file := range files {
					target := filepath.Join(tempDir, file.Name())
					rows += testutils.CommandStdout(t, cat.Cmd{ReadOption: pio.ReadOption{}, ReadPageSize: 1000, SampleRatio: 1.0, Format: "jsonl", URI: target})
					require.Empty(t, testutils.ChunkPathMismatches(t, target))
					require.True(t, testutils.HasSameSchema(splitCmd.URI, target))
				}
				require.Equal(t, testutils.LoadExpected(t, "../../testdata/golden/cat-good-jsonl.jsonl"), rows)
			})
		}
	})

	// Up to v1.58.4, opening case-colliding-columns.parquet panicked, variant-layouts.parquet failed
	// to read its LIST and MAP of VARIANT and to write its OPTIONAL VARIANT, and legacy-time-types.parquet
	// was written with local times. The last gains logical types, so its schema differs.
	t.Run("read-back", func(t *testing.T) {
		for source, sameSchema := range map[string]bool{"case-colliding-columns.parquet": true, "variant-layouts.parquet": true, "legacy-time-types.parquet": false} {
			t.Run(source, func(t *testing.T) {
				tempDir := t.TempDir()
				splitCmd := Cmd{
					ReadOption:   pio.ReadOption{},
					ReadPageSize: 1000,
					URI:          filepath.Join("../../testdata", source),
					RecordCount:  1,
					NameFormat:   filepath.Join(tempDir, "ut-%d.parquet"),
				}
				require.NoError(t, splitCmd.Run(context.Background()))

				files, err := os.ReadDir(tempDir)
				require.NoError(t, err)

				catCmd := cat.Cmd{ReadOption: pio.ReadOption{}, ReadPageSize: 1000, SampleRatio: 1.0, Format: "jsonl", URI: splitCmd.URI}
				expected := testutils.CommandStdout(t, catCmd)
				require.Len(t, files, strings.Count(expected, "\n"))
				wantTimes := testutils.TimeAnnotations(t, splitCmd.URI)
				if source == "legacy-time-types.parquet" {
					wantTimes = testutils.LegacyTimeTypesWritten
				}
				var rows string
				for _, file := range files {
					catCmd.URI = filepath.Join(tempDir, file.Name())
					rows += testutils.CommandStdout(t, catCmd)
					require.Equal(t, sameSchema, testutils.HasSameSchema(splitCmd.URI, catCmd.URI))
					require.Equal(t, wantTimes, testutils.TimeAnnotations(t, catCmd.URI))
				}
				require.Equal(t, expected, rows)
			})
		}
	})
}

// cat prints an absent VARIANT and one that encodes null alike, so compare the stored levels and bytes.
func TestCmdVariantNulls(t *testing.T) {
	tempDir := t.TempDir()
	splitCmd := Cmd{
		ReadOption:   pio.ReadOption{},
		ReadPageSize: 1000,
		URI:          "../../testdata/variant-layouts.parquet",
		RecordCount:  2,
		NameFormat:   filepath.Join(tempDir, "ut-%d.parquet"),
	}
	require.NoError(t, splitCmd.Run(context.Background()))

	files, err := os.ReadDir(tempDir)
	require.NoError(t, err)
	require.Len(t, files, 3)
	got := map[string][]string{}
	for _, file := range files {
		for path, entries := range testutils.RawColumns(t, filepath.Join(tempDir, file.Name())) {
			got[path] = append(got[path], entries...)
		}
	}
	require.Equal(t, testutils.RawColumns(t, splitCmd.URI), got)
}

var (
	splitEncryptionFooterKey = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
	splitEncryptionColumnKey = "MTIzNDU2Nzg5MDEyMzQ1MA=="
)

func TestCmdEncryption(t *testing.T) {
	source := filepath.Join("..", "..", "testdata", "good.parquet")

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
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  splitEncryptionFooterKey,
			},
			readOption:  pio.ReadOption{FooterKey: splitEncryptionFooterKey},
			footerMagic: "PARE",
		},
		{
			name: "encrypted-footer-column-keys",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  splitEncryptionFooterKey,
				WriterColumnKeys: []string{"shoe_name=" + splitEncryptionColumnKey},
			},
			readOption: pio.ReadOption{
				FooterKey:  splitEncryptionFooterKey,
				ColumnKeys: []string{"shoe_name=" + splitEncryptionColumnKey},
			},
			footerMagic: "PARE",
		},
		{
			name: "plaintext-footer-column-keys",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  splitEncryptionFooterKey,
				WriterColumnKeys: []string{"shoe_name=" + splitEncryptionColumnKey},
				PlaintextFooter:  true,
			},
			readOption: pio.ReadOption{
				FooterKey:  splitEncryptionFooterKey,
				ColumnKeys: []string{"shoe_name=" + splitEncryptionColumnKey},
			},
			footerMagic: "PAR1",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			cmd := Cmd{
				ReadOption:   pio.ReadOption{},
				WriteOption:  tc.writeOption,
				ReadPageSize: 1000,
				RecordCount:  2,
				NameFormat:   filepath.Join(tempDir, "part-%d.parquet"),
				URI:          source,
			}
			require.NoError(t, cmd.Run(context.Background()))

			files, err := os.ReadDir(tempDir)
			require.NoError(t, err)
			require.Equal(t, 2, len(files))

			var totalRows int64
			for _, file := range files {
				path := filepath.Join(tempDir, file.Name())
				require.Equal(t, tc.footerMagic, testutils.ParquetFooterMagic(t, path))
				reader, err := pio.NewParquetFileReader(context.Background(), path, tc.readOption)
				require.NoError(t, err)
				totalRows += reader.NumRows()
				_ = reader.PFile.Close()
			}
			require.Equal(t, int64(3), totalRows)
		})
	}
}

func TestCmdEncryptionErrors(t *testing.T) {
	source := filepath.Join("..", "..", "testdata", "good.parquet")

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
				WriterColumnKeys: []string{"shoe_name=" + splitEncryptionColumnKey},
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
				WriterFooterKey:  splitEncryptionFooterKey,
				WriterColumnKeys: []string{"missing=" + splitEncryptionColumnKey},
			},
			errMsg: "writer column key path [missing] not found in schema",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			cmd := Cmd{
				ReadOption:   pio.ReadOption{},
				WriteOption:  tc.writeOption,
				ReadPageSize: 1000,
				RecordCount:  2,
				NameFormat:   filepath.Join(tempDir, "part-%d.parquet"),
				URI:          source,
			}
			err := cmd.Run(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func TestCheckNameFormat(t *testing.T) {
	testCases := map[string]error{
		// good
		"%b":    nil,
		"%3d":   nil,
		"%03o":  nil,
		"%x":    nil,
		"%3X":   nil,
		"%05d":  nil,
		"%08x":  nil,
		"%012o": nil,
		// bad
		"foobar":  fmt.Errorf("lack of useable ver"),
		"%%":      fmt.Errorf("lack of useable ver"),
		"%s":      fmt.Errorf("is not an allowed format verb"),
		"%0.7f":   fmt.Errorf("is not an allowed format verb"),
		"%d-%02x": fmt.Errorf("has more than one useable verb"),
	}

	for name, expected := range testCases {
		t.Run(name, func(t *testing.T) {
			err := checkNameFormat(name)
			if expected != nil {
				require.Error(t, err)
				require.Contains(t, err.Error(), expected.Error())
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// The page limit trips while the first target is still mid-write.
func TestCmdFailureLeavesNoReadableOutput(t *testing.T) {
	tempDir := t.TempDir()
	cmd := Cmd{
		ReadOption:   pio.ReadOption{MaxPageSize: 50},
		ReadPageSize: 1,
		RecordCount:  2,
		NameFormat:   filepath.Join(tempDir, "%d.parquet"),
		URI:          "../../testdata/repeated-row-group.parquet",
	}
	require.ErrorContains(t, cmd.Run(context.Background()), "exceeds limit 50")
	require.FileExists(t, filepath.Join(tempDir, "0.parquet"))
	_, err := pio.NewParquetFileReader(context.Background(), filepath.Join(tempDir, "0.parquet"), pio.ReadOption{})
	require.Error(t, err, "partial output must not open as Parquet")
}

// cancelOnFile reports cancellation once split has written the PAR1 magic to path.
type cancelOnFile struct {
	context.Context
	path string
	once sync.Once
	done chan struct{}
}

func (c *cancelOnFile) cancelled() bool {
	if info, err := os.Stat(c.path); err == nil && info.Size() >= 4 {
		c.once.Do(func() { close(c.done) })
		return true
	}
	return false
}

func (c *cancelOnFile) Done() <-chan struct{} {
	c.cancelled()
	return c.done
}

func (c *cancelOnFile) Err() error {
	if c.cancelled() {
		return context.Canceled
	}
	return nil
}

// Target 0 is finished when target 1 opens, so only target 1 is left without a footer.
func TestCmdFailureKeepsFinishedOutput(t *testing.T) {
	tempDir := t.TempDir()
	ctx := &cancelOnFile{Context: context.Background(), path: filepath.Join(tempDir, "1.parquet"), done: make(chan struct{})}
	cmd := Cmd{
		ReadPageSize: 1,
		RecordCount:  2,
		NameFormat:   filepath.Join(tempDir, "%d.parquet"),
		URI:          "../../testdata/good.parquet",
	}
	err := cmd.Run(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "failed to write data from")

	reader, err := pio.NewParquetFileReader(context.Background(), filepath.Join(tempDir, "0.parquet"), pio.ReadOption{})
	require.NoError(t, err)
	defer func() { _ = reader.PFile.Close() }()
	require.Equal(t, int64(2), reader.NumRows())
	require.FileExists(t, ctx.path)
	_, err = pio.NewParquetFileReader(context.Background(), ctx.path, pio.ReadOption{})
	require.Error(t, err, "partial output must not open as Parquet")
}
