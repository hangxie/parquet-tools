package io

import (
	"context"
	"io"

	"github.com/parquet-tools/parquet"
)

// output keeps the file a library writer leaves to its caller.
type output struct {
	PFile io.WriteCloser
}

func (o output) file() io.WriteCloser { return o.PFile }

// fileWriter is an open library writer together with the file it writes.
type fileWriter interface {
	CloseContext(ctx context.Context) error
	file() io.WriteCloser
}

// GenericWriter writes rows of any shape its schema can marshal.
type GenericWriter struct {
	*parquet.Writer[any]
	output
}

// CSVWriter writes CSV records.
type CSVWriter struct {
	*parquet.CSVWriter
	output
}

// JSONWriter writes JSON documents.
type JSONWriter struct {
	*parquet.JSONWriter
	output
}
