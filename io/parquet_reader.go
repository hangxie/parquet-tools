package io

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"slices"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// ReadFile is an open file that several readers can read at once.
type ReadFile interface {
	io.ReaderAt
	io.Closer
	Size() int64
}

// Reader is what the library's row reader offers and its column reader can stand in for, rows aside.
type Reader interface {
	Read(ctx context.Context, dst []any) (int64, error)
	SkipRows(ctx context.Context, num int64) error
	NumRows() int64
	Footer() *format.FileMetaData
	Schema() *parquet.SchemaHandler
	FileCryptoMetaData() *format.FileCryptoMetaData
	GetFooterSize(ctx context.Context) (uint32, error)
	ReadColumnIndex(ctx context.Context, rowGroupIndex, columnChunkIndex int32) (*format.ColumnIndex, error)
	ReadOffsetIndex(ctx context.Context, rowGroupIndex, columnChunkIndex int32) (*format.OffsetIndex, error)
	BloomFilterSize(ctx context.Context, rowGroupIndex, index int32) (int32, error)
	GetAllPageHeaders(ctx context.Context, rowGroupIndex, columnChunkIndex int32) ([]parquet.PageHeaderInfo, error)
	GetFirstDataPageHeader(ctx context.Context, rowGroupIndex, columnChunkIndex int32) (*parquet.PageHeaderInfo, error)
	ReadDictionaryPageValues(ctx context.Context, rowGroupIndex, columnChunkIndex int32) ([]any, error)
	Close() error
	CloseContext(ctx context.Context) error
}

// rowlessReader reads a file whose rows cannot be read; err says why and answers every request for rows.
type rowlessReader struct {
	*parquet.ColumnReader
	err error
}

func (r rowlessReader) Read(context.Context, []any) (int64, error) { return 0, r.err }

func (r rowlessReader) SkipRows(context.Context, int64) error { return r.err }

// openReader opens a row reader on f, or a rowlessReader when only the columns of f are at fault.
func openReader(ctx context.Context, f ReadFile, opts ...parquet.ReaderOption) (Reader, error) {
	rowReader, rowErr := parquet.NewReader[any](ctx, f, f.Size(), opts...)
	if rowErr == nil {
		return rowReader, nil
	}
	columnReader, err := parquet.NewColumnReader(ctx, f, f.Size(), opts...)
	if err != nil {
		return nil, rowErr
	}
	// Any other error, such as a missing key, is for the caller to fix rather than a file to inspect.
	inspectable := errors.Is(rowErr, parquet.ErrInvalidFile) || hasUnknownPhysicalType(columnReader.Footer().Schema)
	// Without a chunk per column, no command can tell which column a chunk holds.
	if !inspectable || !hasChunkPerColumn(columnReader) {
		_ = columnReader.Close()
		return nil, rowErr
	}
	return rowlessReader{columnReader, rowErr}, nil
}

func hasChunkPerColumn(reader *parquet.ColumnReader) bool {
	leaves := len(reader.Schema().Leaves())
	return !slices.ContainsFunc(reader.Footer().RowGroups, func(rowGroup *format.RowGroup) bool {
		return len(rowGroup.Columns) != leaves
	})
}

func hasUnknownPhysicalType(elements []*format.SchemaElement) bool {
	return slices.ContainsFunc(elements, func(element *format.SchemaElement) bool {
		_, err := format.TypeFromString(element.GetType().String())
		return element.IsSetType() && err != nil
	})
}

// ParquetReader is an open Parquet file together with the file handle the library leaves to its caller.
type ParquetReader struct {
	Reader
	PFile ReadFile
	// Footer and SchemaHandler name the schema by internal (Go) names, the form parquet-tools works in.
	Footer        *format.FileMetaData
	SchemaHandler *parquet.SchemaHandler

	options []parquet.ReaderOption
}

// NewParquetRowReader opens URI as NewParquetFileReader does and fails if its rows cannot be read.
func NewParquetRowReader(ctx context.Context, URI string, option ReadOption) (*ParquetReader, error) {
	pr, err := NewParquetFileReader(ctx, URI, option)
	if err != nil {
		return nil, err
	}
	if rowless, ok := pr.Reader.(rowlessReader); ok {
		CloseParquetFileReader(pr)
		return nil, rowless.err
	}
	return pr, nil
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
