package io

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/user"

	"github.com/parquet-tools/parquet-go/source/hdfs"
)

// localFile is a local file that knows its size.
type localFile struct {
	*os.File
	size int64
}

func (f *localFile) Size() int64 { return f.size }

func newLocalReader(_ context.Context, u *url.URL, _ ReadOption) (ReadFile, error) {
	file, err := os.Open(u.Path)
	if err != nil {
		return nil, err
	}
	return newLocalFile(file)
}

// newLocalFile takes over file, and closes it when its size cannot be read.
func newLocalFile(file *os.File) (ReadFile, error) {
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return &localFile{File: file, size: info.Size()}, nil
}

// hdfsUserName is the URI's user, or else the local one.
func hdfsUserName(u *url.URL) string {
	userName := u.User.Username()
	if userName == "" {
		osUser, err := user.Current()
		if err == nil && osUser != nil {
			userName = osUser.Username
		}
	}
	return userName
}

// hdfsWriter closes with the write's context, so an interrupted command stops retrying while HDFS replicates.
type hdfsWriter struct {
	*hdfs.Writer
	ctx context.Context
}

func (w *hdfsWriter) Close() error {
	return w.CloseContext(w.ctx)
}

func newHDFSWriter(ctx context.Context, u *url.URL) (io.WriteCloser, error) {
	fileWriter, err := hdfs.NewWriter(ctx, []string{u.Host}, u.Path, hdfs.WithUser(hdfsUserName(u)))
	if err != nil {
		return nil, fmt.Errorf("failed to open HDFS source [%s]: %w", u.String(), err)
	}
	return &hdfsWriter{Writer: fileWriter, ctx: ctx}, nil
}
