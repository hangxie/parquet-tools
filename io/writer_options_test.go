package io

import (
	"context"
	"math"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/parquet-tools/parquet-go"
	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/internal/buildinfo"
)

func TestParseValueMode(t *testing.T) {
	for _, tc := range []struct {
		name    string
		want    parquet.ValueMode
		invalid bool
	}{
		{"", parquet.ValueModeInterpreted, false}, {"interpreted", parquet.ValueModeInterpreted, false}, {"raw", parquet.ValueModeRaw, false}, {"auto", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseValueMode(tc.name)
			if tc.invalid {
				require.ErrorContains(t, err, "invalid value mode")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestWriterValueModeRejectsInvalidMode(t *testing.T) {
	_, err := NewJSONWriter(context.Background(), filepath.Join(t.TempDir(), "output.parquet"), WriteOption{ValueMode: parquet.ValueMode(99)}, `{"Tag":"name=root","Fields":[{"Tag":"name=Value, type=INT64"}]}`)
	require.ErrorContains(t, err, "unsupported value mode")
}

func TestWriterOptsTruncateLengthLimit(t *testing.T) {
	length := math.MaxInt32
	_, err := writerOpts(WriteOption{BinaryMinMaxTruncateLength: length}, nil)
	require.NoError(t, err)
	if strconv.IntSize == 64 {
		_, err = writerOpts(WriteOption{BinaryMinMaxTruncateLength: length + 1}, nil)
		require.ErrorContains(t, err, "must not exceed 2147483647")
	}
}

func TestWriterCreatedBy(t *testing.T) {
	ctx := t.Context()
	const schema = `{"Tag":"name=root","Fields":[{"Tag":"name=Value, type=INT64"}]}`
	for name, open := range map[string]func(string) (fileWriter, error){
		"csv": func(path string) (fileWriter, error) {
			return NewCSVWriter(ctx, path, WriteOption{}, []string{"name=Value, type=INT64"})
		},
		"json": func(path string) (fileWriter, error) {
			return NewJSONWriter(ctx, path, WriteOption{}, schema)
		},
		"generic": func(path string) (fileWriter, error) {
			return NewGenericWriter(ctx, path, WriteOption{}, schema)
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "output.parquet")
			w, err := open(path)
			require.NoError(t, err)
			require.NoError(t, FinishWrite(ctx, w, path))
			r, err := parquet.OpenColumnFile(ctx, path)
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			require.Equal(t, "parquet-tools "+buildinfo.Version+" parquet "+buildinfo.ParquetVersion, r.Footer().GetCreatedBy())
		})
	}
}
