package io

import (
	"context"
	"io"
	"reflect"

	"github.com/parquet-tools/parquet-go"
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
	lastType  reflect.Type
	lastNeeds bool
}

// Write marshals row to the Parquet writer, unwrapping legacy LIST wrapper structs
// produced by dynamic readers when writing them into a three-level LIST schema.
func (w *GenericWriter) Write(ctx context.Context, row any) error {
	if row != nil {
		if rt := reflect.TypeOf(row); rt != w.lastType {
			w.lastType = rt
			w.lastNeeds = typeNeedsLegacyListUnwrap(w.Schema(), rt)
		}
		if w.lastNeeds {
			row = unwrapLegacyLists(w.Schema(), row)
		}
	}
	return w.Writer.Write(ctx, row)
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
