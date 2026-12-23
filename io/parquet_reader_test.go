package io

import (
	"context"
	"testing"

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
		values, _, _, err := columnReader.ReadColumnByIndex(context.Background(), 0, pr.NumRows())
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
