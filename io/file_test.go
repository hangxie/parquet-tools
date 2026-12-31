package io

import (
	"context"
	"net/url"
	"os"
	"testing"

	"github.com/parquet-tools/parquet-go/source/hdfs"
	"github.com/stretchr/testify/require"
)

func TestNewLocalFile(t *testing.T) {
	t.Run("knows its size", func(t *testing.T) {
		f, err := os.Open("../testdata/good.parquet")
		require.NoError(t, err)
		info, err := f.Stat()
		require.NoError(t, err)

		file, err := newLocalFile(f)
		require.NoError(t, err)
		defer func() { require.NoError(t, file.Close()) }()
		require.Equal(t, info.Size(), file.Size())
	})

	t.Run("size unreadable", func(t *testing.T) {
		f, err := os.Open("../testdata/good.parquet")
		require.NoError(t, err)
		require.NoError(t, f.Close())

		_, err = newLocalFile(f)
		require.ErrorIs(t, err, os.ErrClosed)
	})
}

func TestHDFSUserName(t *testing.T) {
	u, err := url.Parse("hdfs://alice@namenode/path")
	require.NoError(t, err)
	require.Equal(t, "alice", hdfsUserName(u))

	u, err = url.Parse("hdfs://namenode/path")
	require.NoError(t, err)
	require.NotEmpty(t, hdfsUserName(u), "falls back to the local user")
}

func TestHDFSWriterClosesWithItsContext(t *testing.T) {
	// A zero writer holds no file, so its close reports only the context it was given.
	require.NoError(t, (&hdfsWriter{Writer: &hdfs.Writer{}, ctx: context.Background()}).Close())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, (&hdfsWriter{Writer: &hdfs.Writer{}, ctx: ctx}).Close(), context.Canceled)
}
