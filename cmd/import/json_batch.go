package importcmd

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"sync"

	"github.com/parquet-tools/parquet-go"

	pio "github.com/hangxie/parquet-tools/io"
)

// A batch holds up to this many records or bytes of records, whichever comes first.
const (
	jsonBatchRows  = 1024
	jsonBatchBytes = 8 * 1024 * 1024
)

// jsonBatch decodes JSON records on several goroutines and writes them in source order.
type jsonBatch struct {
	writer  *pio.JSONWriter
	data    []byte // buffered line copies for streaming callers (JSONL)
	ends    []int  // ends[i] is where line i stops in data
	rows    []*parquet.JSONRow
	errs    []error
	written int64
}

func newJSONBatch(writer *pio.JSONWriter) *jsonBatch {
	return &jsonBatch{
		writer: writer,
		ends:   make([]int, 0, jsonBatchRows),
		rows:   make([]*parquet.JSONRow, jsonBatchRows),
		errs:   make([]error, jsonBatchRows),
	}
}

// add copies line, as the scanner reuses its buffer, and reports whether the batch is full.
func (b *jsonBatch) add(line []byte) bool {
	b.data = append(b.data, line...)
	b.ends = append(b.ends, len(b.data))
	return len(b.ends) == jsonBatchRows || len(b.data) >= jsonBatchBytes
}

func (b *jsonBatch) line(i int) []byte {
	start := 0
	if i > 0 {
		start = b.ends[i-1]
	}
	return b.data[start:b.ends[i]]
}

// flush writes and empties the buffered JSONL batch. Decode keeps no reference to a line, so the buffer is reused.
func (b *jsonBatch) flush(ctx context.Context) error {
	err := b.flushRecords(ctx, len(b.ends), b.line, b.rejectedJSONL)
	b.data, b.ends = b.data[:0], b.ends[:0]
	return err
}

// writeJSONRecords decodes JSON array elements in bounded batches across cores and writes them in order.
func writeJSONRecords(ctx context.Context, writer *pio.JSONWriter, records []json.RawMessage) error {
	batch := newJSONBatch(writer)
	for start := 0; start < len(records); {
		end, size := start, 0
		for end < len(records) && end-start < jsonBatchRows && (end == start || size+len(records[end]) <= jsonBatchBytes) {
			size += len(records[end])
			end++
		}
		chunk := records[start:end]
		err := batch.flushRecords(
			ctx,
			len(chunk),
			func(i int) []byte { return chunk[i] },
			func(row int64, _ []byte, err error) error {
				return fmt.Errorf("failed to write to parquet file: %w", &parquet.RowError{Row: row, Err: err})
			},
		)
		if err != nil {
			return err
		}
		start = end
	}
	return nil
}

func (b *jsonBatch) flushRecords(
	ctx context.Context,
	n int,
	record func(int) []byte,
	onDecodeErr func(row int64, raw []byte, err error) error,
) error {
	workers := min(runtime.GOMAXPROCS(0), n)
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			for i := worker; i < n; i += workers {
				b.rows[i], b.errs[i] = b.writer.Decode(record(i))
			}
		})
	}
	wg.Wait()

	for i := range n {
		if b.errs[i] != nil {
			return onDecodeErr(b.written, record(i), b.errs[i])
		}
		if err := b.writer.Write(ctx, b.rows[i]); err != nil {
			return fmt.Errorf("failed to write to parquet file: %w", err)
		}
		b.rows[i] = nil
		b.written++
	}
	return nil
}

// rejectedJSONL reports a line that is not a JSON object as invalid JSON, and any other rejected line with its row number.
func (b *jsonBatch) rejectedJSONL(row int64, raw []byte, err error) error {
	var object map[string]any
	if json.Unmarshal(raw, &object) != nil {
		return fmt.Errorf("invalid JSON string: %s", raw)
	}
	return fmt.Errorf("failed to write to parquet file: %w", &parquet.RowError{Row: row, Err: err})
}
