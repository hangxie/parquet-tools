package merge

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/cat"
	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	pio "github.com/hangxie/parquet-tools/io"
)

func TestCmd(t *testing.T) {
	t.Run("error", func(t *testing.T) {
		rOpt := pio.ReadOption{}

		testCases := map[string]struct {
			cmd    Cmd
			errMsg string
		}{
			"pagesize-too-small": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: true, ReadPageSize: 0, Source: []string{"src"}, URI: "dummy"},
				"invalid read page size",
			},
			"source-need-more": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: false, ReadPageSize: 10, Source: []string{"../../testdata/good.parquet"}, URI: "dummy"},
				"needs at least 2 source files",
			},
			"source-unknown-physical-type": {
				Cmd{ReadOption: rOpt, ReadPageSize: 10, Source: []string{"../../testdata/PARQUET-1481.parquet", "../../testdata/PARQUET-1481.parquet"}, URI: "dummy"},
				"unknown physical type",
			},
			"source-non-existent": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: true, ReadPageSize: 10, Source: []string{"does/not/exist1", "does/not/exist2"}, URI: "dummy"},
				"no such file or directory",
			},
			"source-not-parquet": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: false, ReadPageSize: 10, Source: []string{"../../testdata/not-a-parquet-file", "../../testdata/not-a-parquet-file"}, URI: "dummy"},
				"failed to read from",
			},
			"source-diff-schema": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: true, ReadPageSize: 10, Source: []string{"../../testdata/good.parquet", "../../testdata/empty.parquet"}, URI: "dummy"},
				"does not have same schema",
			},
			"target-file": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: false, ReadPageSize: 10, Source: []string{"../../testdata/good.parquet", "../../testdata/good.parquet"}, URI: "://uri"},
				"unable to parse file location",
			},
			"target-write": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: false, ReadPageSize: 10, Source: []string{"../../testdata/good.parquet", "../../testdata/good.parquet"}, URI: "s3://target/target.parquet"},
				"failed to close",
			},
			"int96": {
				Cmd{ReadOption: rOpt, Concurrent: true, FailOnInt96: true, ReadPageSize: 10, Source: []string{"../../testdata/all-types.parquet", "../../testdata/all-types.parquet"}, URI: "dummy"},
				"type INT96 which is not supported",
			},
			"field-delimiter": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: false, ReadPageSize: 10, FieldDelimiter: "::", Source: []string{"../../testdata/good.parquet", "../../testdata/good.parquet"}, URI: "dummy"},
				"field delimiter must be a single character",
			},
		}

		for name, tc := range testCases {
			t.Run(name, func(t *testing.T) {
				err := tc.cmd.Run(context.Background())
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			})
		}
	})

	t.Run("good", func(t *testing.T) {
		rOpt := pio.ReadOption{}
		testCases := map[string]struct {
			cmd      Cmd
			rowCount int64
		}{
			"good": {
				Cmd{ReadOption: rOpt, Concurrent: true, FailOnInt96: false, ReadPageSize: 10, Source: []string{"good.parquet", "good.parquet"}, URI: ""},
				6,
			},
			"all-types": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: false, ReadPageSize: 10, Source: []string{"all-types.parquet", "all-types.parquet"}, URI: ""},
				10,
			},
			"empty": {
				Cmd{ReadOption: rOpt, Concurrent: true, FailOnInt96: false, ReadPageSize: 10, Source: []string{"empty.parquet", "empty.parquet"}, URI: ""},
				0,
			},
			"zero-column": {
				Cmd{ReadOption: rOpt, Concurrent: true, FailOnInt96: false, ReadPageSize: 2, Source: []string{"zero-column.parquet", "zero-column.parquet"}, URI: ""},
				6,
			},
			"top-tag": {
				Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: false, ReadPageSize: 10, Source: []string{"top-level-tag1.parquet", "top-level-tag2.parquet"}, URI: ""},
				6,
			},
		}
		tempDir := t.TempDir()

		for name, tc := range testCases {
			t.Run(name, func(t *testing.T) {
				for i := range tc.cmd.Source {
					tc.cmd.Source[i] = filepath.Join("..", "..", "testdata", tc.cmd.Source[i])
				}
				tc.cmd.URI = filepath.Join(tempDir, name+".parquet")
				err := tc.cmd.Run(context.Background())
				require.NoError(t, err)

				reader, _ := pio.NewParquetFileReader(context.Background(), tc.cmd.URI, rOpt)
				rowCount := reader.NumRows()
				_ = reader.PFile.Close()
				require.Equal(t, tc.rowCount, rowCount)

				require.True(t, testutils.HasSameSchema(tc.cmd.Source[0], tc.cmd.URI))
				require.Empty(t, testutils.ChunkPathMismatches(t, tc.cmd.URI))
			})
		}
	})

	// Merging concatenates rows through the same read/write path, so a source
	// full of NaN and infinities has to come out as itself, twice.
	t.Run("non-finite", func(t *testing.T) {
		rOpt := pio.ReadOption{}
		tempDir := t.TempDir()
		source := "../../testdata/non-finite.parquet"

		cmd := Cmd{ReadOption: rOpt, Concurrent: false, FailOnInt96: false, ReadPageSize: 10, Source: []string{source, source}, URI: filepath.Join(tempDir, "non-finite.parquet")}
		require.NoError(t, cmd.Run(context.Background()))

		catCmd := cat.Cmd{ReadOption: rOpt, ReadPageSize: 1000, SampleRatio: 1.0, Format: "jsonl", URI: cmd.URI}
		stdout, _ := testutils.CaptureStdoutStderr(func() {
			require.NoError(t, catCmd.Run(context.Background()))
		})

		expected := testutils.LoadExpected(t, "../../testdata/golden/cat-non-finite.jsonl")
		require.Equal(t, expected+expected, stdout)
		require.True(t, testutils.HasSameSchema(source, cmd.URI))
	})

	// Both sources hold good.parquet's rows. Their second row's chunks store a corrupt path in one and
	// swapped paths in the other, which a reader matching chunks by stored path fails on or swaps.
	t.Run("column-paths", func(t *testing.T) {
		rOpt := pio.ReadOption{}
		for _, name := range []string{"corrupt-column-path.parquet", "swapped-column-paths.parquet"} {
			t.Run(name, func(t *testing.T) {
				source := filepath.Join("../../testdata", name)
				cmd := Cmd{ReadOption: rOpt, ReadPageSize: 10, Source: []string{source, source}, URI: filepath.Join(t.TempDir(), name)}
				require.NoError(t, cmd.Run(context.Background()))

				stdout := testutils.CommandStdout(t, cat.Cmd{ReadOption: rOpt, ReadPageSize: 1000, SampleRatio: 1.0, Format: "jsonl", URI: cmd.URI})
				expected := testutils.LoadExpected(t, "../../testdata/golden/cat-good-jsonl.jsonl")
				require.Equal(t, expected+expected, stdout)
				require.Empty(t, testutils.ChunkPathMismatches(t, cmd.URI))
				require.True(t, testutils.HasSameSchema(source, cmd.URI))
			})
		}
	})

	// Up to v1.58.4, opening case-colliding-columns.parquet panicked, variant-layouts.parquet failed
	// to read its LIST and MAP of VARIANT and to write its OPTIONAL VARIANT, and legacy-time-types.parquet
	// was written with local times. The last gains logical types, so its schema differs.
	t.Run("read-back", func(t *testing.T) {
		rOpt := pio.ReadOption{}
		for name, sameSchema := range map[string]bool{"case-colliding-columns.parquet": true, "variant-layouts.parquet": true, "legacy-time-types.parquet": false} {
			t.Run(name, func(t *testing.T) {
				source := filepath.Join("../../testdata", name)
				cmd := Cmd{ReadOption: rOpt, ReadPageSize: 10, Source: []string{source, source}, URI: filepath.Join(t.TempDir(), name)}
				require.NoError(t, cmd.Run(context.Background()))

				catCmd := cat.Cmd{ReadOption: rOpt, ReadPageSize: 1000, SampleRatio: 1.0, Format: "jsonl", URI: source}
				expected := testutils.CommandStdout(t, catCmd)
				catCmd.URI = cmd.URI
				require.Equal(t, expected+expected, testutils.CommandStdout(t, catCmd))
				require.Equal(t, sameSchema, testutils.HasSameSchema(source, cmd.URI))
				wantTimes := testutils.TimeAnnotations(t, source)
				if name == "legacy-time-types.parquet" {
					wantTimes = testutils.LegacyTimeTypesWritten
				}
				require.Equal(t, wantTimes, testutils.TimeAnnotations(t, cmd.URI))
			})
		}
	})

	// cat prints an absent VARIANT and one that encodes null alike, so compare the stored levels and bytes.
	t.Run("variant-nulls", func(t *testing.T) {
		source := "../../testdata/variant-layouts.parquet"
		cmd := Cmd{ReadOption: pio.ReadOption{}, ReadPageSize: 10, Source: []string{source, source}, URI: filepath.Join(t.TempDir(), "merged.parquet")}
		require.NoError(t, cmd.Run(context.Background()))

		want := testutils.RawColumns(t, source)
		for path, entries := range want {
			want[path] = slices.Concat(entries, entries)
		}
		require.Equal(t, want, testutils.RawColumns(t, cmd.URI))
	})

	// The writer schema comes from the schema renderers, so every LIST and MAP layout
	// must render the way parquet-go reads it or the merged rows lose their values.
	t.Run("list-map-layout", func(t *testing.T) {
		rOpt := pio.ReadOption{}
		source := "../../testdata/list-map-layout.parquet"

		cmd := Cmd{ReadOption: rOpt, ReadPageSize: 10, Source: []string{source, source}, URI: filepath.Join(t.TempDir(), "list-map-layout.parquet")}
		require.NoError(t, cmd.Run(context.Background()))

		catCmd := cat.Cmd{ReadOption: rOpt, ReadPageSize: 1000, SampleRatio: 1.0, Format: "jsonl", URI: cmd.URI}
		stdout, _ := testutils.CaptureStdoutStderr(func() {
			require.NoError(t, catCmd.Run(context.Background()))
		})

		expected := testutils.LoadExpected(t, "../../testdata/golden/cat-list-map-layout.jsonl")
		require.Equal(t, expected+expected, stdout)
	})

	t.Run("repeat", func(t *testing.T) {
		rOpt := pio.ReadOption{}
		tempDir := t.TempDir()
		source := "../../testdata/all-types.parquet"

		cmd := Cmd{ReadOption: rOpt, Concurrent: true, FailOnInt96: false, ReadPageSize: 10, Source: []string{source, source}, URI: ""}
		cmd.URI = filepath.Join(tempDir, "1.parquet")
		require.Nil(t, cmd.Run(context.Background()))

		reader, _ := pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
		rowCount := reader.NumRows()
		_ = reader.PFile.Close()
		require.Equal(t, int64(10), rowCount)
		require.True(t, testutils.HasSameSchema(source, cmd.URI))

		cmd.Source = []string{cmd.URI, source}
		cmd.URI = filepath.Join(tempDir, "2.parquet")
		require.Nil(t, cmd.Run(context.Background()))

		reader, _ = pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
		rowCount = reader.NumRows()
		_ = reader.PFile.Close()
		require.Equal(t, int64(15), rowCount)
		require.True(t, testutils.HasSameSchema(source, cmd.URI))

		cmd.Source = []string{cmd.URI, source}
		cmd.URI = filepath.Join(tempDir, "3.parquet")
		require.Nil(t, cmd.Run(context.Background()))

		reader, _ = pio.NewParquetFileReader(context.Background(), cmd.URI, rOpt)
		rowCount = reader.NumRows()
		_ = reader.PFile.Close()
		require.Equal(t, int64(20), rowCount)
		require.True(t, testutils.HasSameSchema(source, cmd.URI))
	})

	t.Run("different-compression", func(t *testing.T) {
		tempDir := t.TempDir()
		sourceGZIP := "../../testdata/good.parquet"
		sourceSnappy := "../../testdata/good-snappy.parquet"

		mergedFile := filepath.Join(tempDir, "merged.parquet")
		mergeCmd := Cmd{
			ReadOption:   pio.ReadOption{},
			ReadPageSize: 10,
			Source:       []string{sourceGZIP, sourceSnappy},
			URI:          mergedFile,
		}
		require.NoError(t, mergeCmd.Run(context.Background()))

		reader, _ := pio.NewParquetFileReader(context.Background(), mergedFile, pio.ReadOption{})
		rowCount := reader.NumRows()
		_ = reader.PFile.Close()
		require.Equal(t, int64(6), rowCount)

		require.True(t, testutils.HasSameSchema(sourceGZIP, mergedFile))
	})

	t.Run("optional-list", func(t *testing.T) {
		tempDir := t.TempDir()
		resultFile := filepath.Join(tempDir, "ut.parquet")
		mergeCmd := Cmd{
			ReadOption:   pio.ReadOption{},
			ReadPageSize: 11000,
			Source:       []string{"../../testdata/optional-fields.parquet", "../../testdata/optional-fields.parquet"},
			URI:          resultFile,
		}

		err := mergeCmd.Run(context.Background())
		require.NoError(t, err)

		require.True(t, testutils.HasSameSchema("../../testdata/optional-fields.parquet", resultFile))

		catCmd := cat.Cmd{
			ReadOption:   pio.ReadOption{},
			ReadPageSize: 1000,
			SampleRatio:  1.0,
			Format:       "json",
			GeoFormat:    "geojson",
			URI:          resultFile,
		}
		stdout, _ := testutils.CaptureStdoutStderr(func() {
			require.NoError(t, catCmd.Run(context.Background()))
		})
		require.Equal(t, testutils.LoadExpected(t, "../../testdata/golden/merge-optional-fields-json.json"), stdout)
	})
}

var (
	mergeEncryptionFooterKey = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
	mergeEncryptionColumnKey = "MTIzNDU2Nzg5MDEyMzQ1MA=="
)

func TestCmdEncryption(t *testing.T) {
	sources := []string{
		filepath.Join("..", "..", "testdata", "good.parquet"),
		filepath.Join("..", "..", "testdata", "good.parquet"),
	}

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
				WriterFooterKey:  mergeEncryptionFooterKey,
			},
			readOption:  pio.ReadOption{FooterKey: mergeEncryptionFooterKey},
			footerMagic: "PARE",
		},
		{
			name: "encrypted-footer-column-keys",
			writeOption: pio.WriteOption{
				CompressionCodec: "SNAPPY",
				DataPageVersion:  2,
				PageSize:         1024 * 1024,
				RowGroupSize:     128 * 1024 * 1024,
				WriterFooterKey:  mergeEncryptionFooterKey,
				WriterColumnKeys: []string{"shoe_name=" + mergeEncryptionColumnKey},
			},
			readOption: pio.ReadOption{
				FooterKey:  mergeEncryptionFooterKey,
				ColumnKeys: []string{"shoe_name=" + mergeEncryptionColumnKey},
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
				WriterFooterKey:  mergeEncryptionFooterKey,
				WriterColumnKeys: []string{"shoe_name=" + mergeEncryptionColumnKey},
				PlaintextFooter:  true,
			},
			readOption: pio.ReadOption{
				FooterKey:  mergeEncryptionFooterKey,
				ColumnKeys: []string{"shoe_name=" + mergeEncryptionColumnKey},
			},
			footerMagic: "PAR1",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			uri := filepath.Join(tempDir, tc.name+".parquet")
			cmd := Cmd{
				ReadOption:   pio.ReadOption{},
				WriteOption:  tc.writeOption,
				ReadPageSize: 10,
				Source:       sources,
				URI:          uri,
			}
			require.NoError(t, cmd.Run(context.Background()))
			require.Equal(t, tc.footerMagic, testutils.ParquetFooterMagic(t, uri))

			reader, err := pio.NewParquetFileReader(context.Background(), uri, tc.readOption)
			require.NoError(t, err)
			require.Equal(t, int64(6), reader.NumRows())
			_ = reader.PFile.Close()
		})
	}
}

func TestCmdEncryptionErrors(t *testing.T) {
	sources := []string{
		filepath.Join("..", "..", "testdata", "good.parquet"),
		filepath.Join("..", "..", "testdata", "good.parquet"),
	}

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
				WriterColumnKeys: []string{"shoe_name=" + mergeEncryptionColumnKey},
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
				WriterFooterKey:  mergeEncryptionFooterKey,
				WriterColumnKeys: []string{"missing=" + mergeEncryptionColumnKey},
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
				ReadPageSize: 10,
				Source:       sources,
				URI:          filepath.Join(tempDir, tc.name+".parquet"),
			}
			err := cmd.Run(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errMsg)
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

func BenchmarkMergeCmd(b *testing.B) {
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

	cmd := Cmd{
		ReadOption:   pio.ReadOption{},
		ReadPageSize: 1000,
		Source:       slices.Repeat([]string{"../../build/benchmark.parquet"}, 3),
		URI:          "../../build/merged.parquet",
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
}

func TestCmdFailureLeavesNoReadableOutput(t *testing.T) {
	uri := filepath.Join(t.TempDir(), "out.parquet")
	cmd := Cmd{
		ReadOption:   pio.ReadOption{MaxPageSize: 10},
		ReadPageSize: 1,
		Source:       []string{"../../testdata/good.parquet", "../../testdata/good.parquet"},
		URI:          uri,
	}
	require.ErrorContains(t, cmd.Run(context.Background()), "exceeds limit 10")
	require.FileExists(t, uri)
	_, err := pio.NewParquetFileReader(context.Background(), uri, pio.ReadOption{})
	require.Error(t, err, "partial output must not open as Parquet")
}
