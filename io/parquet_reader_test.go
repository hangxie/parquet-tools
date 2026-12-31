package io

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"
)

func TestReadRows(t *testing.T) {
	pr, err := NewParquetFileReader(context.Background(), "../testdata/good.parquet", ReadOption{})
	require.NoError(t, err)
	defer CloseParquetFileReader(pr)

	t.Run("short read ends the file without error", func(t *testing.T) {
		n, err := pr.ReadRows(context.Background(), make([]any, pr.NumRows()+1))
		require.NoError(t, err)
		require.Equal(t, int(pr.NumRows()), n)
	})

	t.Run("other errors pass through", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := pr.ReadRows(ctx, make([]any, 1))
		require.ErrorIs(t, err, context.Canceled)
	})
}

// Commands decide what to show for an UNKNOWN column, so a value stored in one does not fail the read.
func TestReadRowsUnknownValues(t *testing.T) {
	for name, batchSize := range map[string]int{"one batch": 4, "row by row": 1} {
		t.Run(name, func(t *testing.T) {
			pr, err := NewParquetFileReader(context.Background(), "../testdata/unknown-type.parquet", ReadOption{})
			require.NoError(t, err)
			defer CloseParquetFileReader(pr)

			var rows []any
			for {
				batch := make([]any, batchSize)
				n, err := pr.ReadRows(context.Background(), batch)
				require.NoError(t, err)
				rows = append(rows, batch[:n]...)
				if n < batchSize {
					break
				}
			}
			require.Len(t, rows, 3)
		})
	}
}

func TestIgnoreUnknownValues(t *testing.T) {
	unknown := &parquet.UnknownValueError{}
	other := errors.New("other")
	testCases := map[string]struct {
		err  error
		want error
	}{
		"nil":                 {},
		"unknown values":      {err: unknown},
		"wrapped":             {err: fmt.Errorf("read: %w", unknown)},
		"other error":         {err: other, want: other},
		"reset also required": {err: errors.Join(parquet.ErrResetRequired, unknown), want: parquet.ErrResetRequired},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := IgnoreUnknownValues(tc.err)
			if tc.want == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestOpenReader(t *testing.T) {
	data, err := os.ReadFile("../testdata/good.parquet")
	require.NoError(t, err)
	unknownType, err := os.ReadFile("../testdata/PARQUET-1481.parquet")
	require.NoError(t, err)
	testCases := map[string]struct {
		data    []byte
		rowless bool
		errMsg  string
	}{
		"good":                  {data: data},
		"unknown-physical-type": {data: unknownType, rowless: true},
		"truncated":             {data: data[:len(data)-1], errMsg: "read footer"},
		"invalid-column-chunk": {
			data: patchFooter(t, data, func(footer *format.FileMetaData) {
				footer.RowGroups[0].Columns[1].MetaData.TotalCompressedSize = 0
			}),
			rowless: true,
		},
		"invalid-decimal": {
			data: patchFooter(t, data, func(footer *format.FileMetaData) {
				footer.Schema[1].LogicalType = &format.LogicalType{DECIMAL: &format.DecimalType{Scale: 5}}
			}),
			rowless: true,
		},
		// A column reader opens these too, but no command can match their chunks to columns.
		"missing-column-chunk": {
			data: patchFooter(t, data, func(footer *format.FileMetaData) {
				footer.RowGroups[0].Columns = footer.RowGroups[0].Columns[:1]
			}),
			errMsg: "row group has 1 column chunks for 2 leaf columns",
		},
		"extra-column-chunk": {
			data: patchFooter(t, data, func(footer *format.FileMetaData) {
				footer.RowGroups[0].Columns = append(footer.RowGroups[0].Columns, footer.RowGroups[0].Columns[0])
			}),
			errMsg: "row group has 3 column chunks for 2 leaf columns",
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			reader, err := openReader(context.Background(), memFile{bytes.NewReader(tc.data)})
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.rowless, reflect.TypeOf(reader) == reflect.TypeFor[rowlessReader]())
			require.NoError(t, reader.Close())
		})
	}
}

func TestRowlessReader(t *testing.T) {
	pr, err := NewParquetFileReader(context.Background(), "../testdata/PARQUET-1481.parquet", ReadOption{})
	require.NoError(t, err)
	defer CloseParquetFileReader(pr)
	require.Equal(t, int64(34), pr.NumRows())

	for name, read := range map[string]func() error{
		"Read": func() error {
			_, err := pr.Read(context.Background(), make([]any, 1))
			return err
		},
		"ReadRows": func() error {
			_, err := pr.ReadRows(context.Background(), make([]any, 1))
			return err
		},
		"SkipRows": func() error { return pr.SkipRows(context.Background(), 0) },
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, read(), "unknown physical type")
		})
	}
}

func TestNewParquetRowReader(t *testing.T) {
	testCases := map[string]struct {
		uri    string
		errMsg string
	}{
		"good":                  {uri: "../testdata/good.parquet"},
		"non-existent":          {uri: "file/does/not/exist", errMsg: "no such file or directory"},
		"unknown-physical-type": {uri: "../testdata/PARQUET-1481.parquet", errMsg: "unknown physical type"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pr, err := NewParquetRowReader(context.Background(), tc.uri, ReadOption{})
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			defer CloseParquetFileReader(pr)
			n, err := pr.ReadRows(context.Background(), make([]any, 1))
			require.NoError(t, err)
			require.Equal(t, 1, n)
		})
	}
}

// memFile is an in-memory ReadFile.
type memFile struct{ *bytes.Reader }

func (memFile) Close() error { return nil }

// patchFooter returns a copy of a Parquet file with its footer changed by patch.
func patchFooter(t *testing.T, data []byte, patch func(*format.FileMetaData)) []byte {
	t.Helper()
	footerStart := len(data) - 8 - int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	in := thrift.NewTMemoryBuffer()
	_, err := in.Write(data[footerStart : len(data)-8])
	require.NoError(t, err)
	footer := format.NewFileMetaData()
	require.NoError(t, footer.Read(context.Background(), thrift.NewTCompactProtocolConf(in, &thrift.TConfiguration{})))
	patch(footer)
	out := thrift.NewTMemoryBuffer()
	require.NoError(t, footer.Write(context.Background(), thrift.NewTCompactProtocolConf(out, &thrift.TConfiguration{})))
	patched := slices.Concat(data[:footerStart], out.Bytes())
	patched = binary.LittleEndian.AppendUint32(patched, uint32(out.Len()))
	return append(patched, "PAR1"...)
}

func TestFooterKeyMetadata(t *testing.T) {
	testCases := map[string]struct {
		uri    string
		option ReadOption
		want   string
	}{
		"encrypted-footer":  {encryptedFooterURI, encryptedReadOption(), "a2Y="},
		"plaintext-footer":  {encryptedColumnURI, encryptedReadOption(), "a2Y="},
		"not-encrypted":     {"../testdata/good.parquet", ReadOption{}, ""},
		"uniform-encrypted": {encryptedUniformURI, ReadOption{FooterKey: testFooterKey}, "a2Y="},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pr, err := NewParquetFileReader(context.Background(), tc.uri, tc.option)
			require.NoError(t, err)
			defer CloseParquetFileReader(pr)

			require.Equal(t, tc.want, pr.FooterKeyMetadata())
		})
	}
}

func TestOpenColumnReader(t *testing.T) {
	pr, err := NewParquetFileReader(context.Background(), "../testdata/good.parquet", ReadOption{})
	require.NoError(t, err)
	defer CloseParquetFileReader(pr)

	t.Run("reads a column", func(t *testing.T) {
		columnReader, err := pr.OpenColumnReader(context.Background())
		require.NoError(t, err)
		values, _, _, err := columnReader.ReadColumn(context.Background(), columnReader.Schema().Leaves()[0], pr.NumRows())
		require.NoError(t, err)
		require.Len(t, values, int(pr.NumRows()))
		require.NoError(t, columnReader.Close())
	})

	t.Run("open failure", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := pr.OpenColumnReader(ctx)
		require.ErrorIs(t, err, context.Canceled)
	})
}
