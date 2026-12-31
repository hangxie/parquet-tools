package io

import (
	"context"
	"encoding/base64"
	"errors"
	"io"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// ReadFile is an open file that several readers can read at once.
type ReadFile interface {
	io.ReaderAt
	io.Closer
	Size() int64
}

// ParquetReader is an open Parquet file together with the file handle the library leaves to its caller.
type ParquetReader struct {
	*parquet.Reader[any]
	PFile ReadFile
	// Footer and SchemaHandler name the schema by internal (Go) names, the form parquet-tools works in.
	Footer        *format.FileMetaData
	SchemaHandler *parquet.SchemaHandler

	options []parquet.ReaderOption
}

// ReadRows reads up to len(dst) rows into dst; fewer than len(dst) means the file has no more.
func (r *ParquetReader) ReadRows(ctx context.Context, dst []any) (int, error) {
	n, err := r.Read(ctx, dst)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return int(n), IgnoreUnknownValues(err)
}

// IgnoreUnknownValues drops the error a read gives with values stored in UNKNOWN columns, which cat hides unless --raw-unknown and writers refuse.
func IgnoreUnknownValues(err error) error {
	var unknown *parquet.UnknownValueError
	// A failed read that blocks the next one still fails, whatever else it reports.
	if !errors.Is(err, parquet.ErrResetRequired) && errors.As(err, &unknown) {
		return nil
	}
	return err
}

// FooterKeyMetadata returns the footer key metadata, base64-encoded, or "" when the file carries none.
func (r *ParquetReader) FooterKeyMetadata() string {
	keyMetadata := r.Footer.GetFooterSigningKeyMetadata()
	if fileCrypto := r.FileCryptoMetaData(); fileCrypto != nil {
		keyMetadata = fileCrypto.GetKeyMetadata()
	}
	if len(keyMetadata) == 0 {
		return ""
	}
	return base64.StdEncoding.EncodeToString(keyMetadata)
}

// OpenColumnReader opens a ColumnReader on r's file with the options r was opened with; it reads the footer again.
func (r *ParquetReader) OpenColumnReader(ctx context.Context) (*parquet.ColumnReader, error) {
	return parquet.NewColumnReader(ctx, r.PFile, r.PFile.Size(), r.options...)
}
