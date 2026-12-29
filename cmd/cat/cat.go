package cat

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"runtime"
	"sync"

	"golang.org/x/sync/errgroup"

	pio "github.com/hangxie/parquet-tools/io"
	pschema "github.com/hangxie/parquet-tools/schema"
)

// Cmd is a kong command for cat
type Cmd struct {
	Concurrent   bool    `help:"enable concurrent output" default:"false"`
	FailOnInt96  bool    `help:"fail command if INT96 data type is present." name:"fail-on-int96" default:"false"`
	Format       string  `short:"f" help:"output format (json/jsonl/csv/tsv)" enum:"json,jsonl,csv,tsv" default:"json"`
	GeoFormat    string  `help:"experimental, output format (geojson/hex/base64/hybrid) for geospatial fields" enum:"geojson,hex,base64,hybrid" default:"geojson"`
	Limit        uint64  `short:"l" help:"Max number of rows to output, 0 means no limit." default:"0"`
	NoHeader     bool    `help:"(CSV/TSV only) do not output field name as header" default:"false"`
	RawUnknown   bool    `help:"output actual physical value for UNKNOWN logical type columns instead of null" name:"raw-unknown" default:"false"`
	ReadPageSize int     `help:"Page size to read from Parquet." default:"1000"`
	SampleRatio  float32 `short:"s" help:"Sample ratio (0.0-1.0)." default:"1.0"`
	Skip         int64   `short:"k" help:"Skip rows before apply other logics." default:"0"`
	URI          string  `arg:"" predictor:"file" help:"URI of Parquet file."`
	ValueMode    string  `name:"value-mode" help:"output value representation (interpreted/raw); raw uses physical values and base64 for byte-backed columns, preserving text columns." enum:"interpreted,raw" default:"interpreted"`
	pio.ReadOption
}

var delimiter = map[string]struct {
	begin          string
	lineDelimiter  string
	fieldDelimiter rune
	end            string
}{
	"json":  {"[", ",", ' ', "]"},
	"jsonl": {"", "\n", ' ', ""},
	"csv":   {"", "\n", ',', ""},
	"tsv":   {"", "\n", '\t', ""},
}

// Run does actual cat job
func (c Cmd) Run(ctx context.Context) error {
	if _, err := pio.ParseValueMode(c.ValueMode); err != nil {
		return err
	}
	if c.ReadPageSize < 1 {
		return fmt.Errorf("invalid read page size %d, needs to be at least 1", c.ReadPageSize)
	}
	if c.Skip < 0 {
		return fmt.Errorf("invalid skip %d, needs to be greater than or equal to 0", c.Skip)
	}
	if c.Limit == 0 {
		c.Limit = ^uint64(0)
	}
	// note that sampling rate at 0.0 is allowed, while it does not output anything
	if c.SampleRatio < 0.0 || c.SampleRatio > 1.0 {
		return fmt.Errorf("invalid sampling %f, needs to be between 0.0 and 1.0", c.SampleRatio)
	}
	if _, ok := delimiter[c.Format]; !ok {
		return fmt.Errorf("unknown format: [%s]", c.Format)
	}

	fileReader, err := pio.NewParquetRowReader(ctx, c.URI, c.ReadOption)
	if err != nil {
		return err
	}
	defer pio.CloseParquetFileReader(fileReader)

	return c.outputRows(ctx, fileReader, os.Stdout)
}

func (c *Cmd) outputHeader(schemaRoot *pschema.SchemaNode) ([]string, string, error) {
	if c.Format != "csv" && c.Format != "tsv" {
		// only CSV and TSV need header
		return nil, "", nil
	}

	fieldList := make([]string, len(schemaRoot.Children))
	for index, child := range schemaRoot.Children {
		if len(child.Children) != 0 {
			return nil, "", fmt.Errorf("field [%s] is not scalar type, cannot output in %s format", child.Name, c.Format)
		}
		if c.ValueMode != "raw" && child.LogicalType != nil && (child.LogicalType.IsSetGEOGRAPHY() || child.LogicalType.IsSetGEOMETRY()) {
			return nil, "", fmt.Errorf("field [%s] is not scalar type, cannot output in %s format", child.Name, c.Format)
		}
		fieldList[index] = child.ExNamePath[len(child.ExNamePath)-1]
	}

	if c.NoHeader {
		return fieldList, "", nil
	}
	formatter := newRowFormatter(c.Format)
	if err := formatter.encodeRecord(fieldList); err != nil {
		return nil, "", err
	}
	return fieldList, formatter.buffer.String(), nil
}

func mapToStrList(flatValues map[string]any, fieldList []string) []string {
	values := make([]string, len(fieldList))
	for index, field := range fieldList {
		switch val := flatValues[field].(type) {
		case nil:
			// nil is just empty in CSV/TSV
		default:
			values[index] = fmt.Sprint(val)
		}
	}
	return values
}

// unknownColumnNames returns the external names of all leaf nodes whose
// logical type is UNKNOWN. These columns must be nulled out by default.
func unknownColumnNames(root *pschema.SchemaNode) map[string]struct{} {
	cols := map[string]struct{}{}
	for _, child := range root.Children {
		if child.LogicalType != nil && child.LogicalType.IsSetUNKNOWN() {
			cols[child.Name] = struct{}{}
		}
	}
	return cols
}

func nullifyUnknownCols(rowStruct any, unknownCols map[string]struct{}) {
	if len(unknownCols) == 0 {
		return
	}
	m, ok := rowStruct.(map[string]any)
	if !ok {
		return
	}
	for col := range unknownCols {
		m[col] = nil
	}
}

func (c Cmd) outputRows(ctx context.Context, fileReader *pio.ParquetReader, output io.Writer) error {
	// cat reports neither encoding nor bloom filters, so skip the per-column
	// page and bloom filter header reads that populating them would cost.
	schemaOption := pschema.SchemaOption{
		FailOnInt96:      c.FailOnInt96,
		SkipPageEncoding: true,
		SkipBloomFilter:  true,
	}
	schemaRoot, err := pschema.NewSchemaTree(ctx, fileReader, schemaOption)
	if err != nil {
		return err
	}

	// CSV and TSV do not support nested schema
	fieldList, header, err := c.outputHeader(schemaRoot)
	if err != nil {
		return err
	}
	unknownCols := unknownColumnNames(schemaRoot)

	// skip rows
	if err := fileReader.SkipRows(ctx, c.Skip); err != nil {
		return err
	}

	// Always use at least 2 goroutines: encoder + printer
	// In non-concurrent mode, use single encoder, otherwise use multiple encoders
	concurrency := 1
	if c.Concurrent {
		concurrency = runtime.NumCPU()
	}

	// Use a single errgroup for all goroutines
	g, gctx := errgroup.WithContext(ctx)

	// One batch of queue lets the producer decode the next batch while encoders work.
	rowChan := make(chan any, c.ReadPageSize)
	outputChan := make(chan encodedRow, concurrency*formatterPoolSize)
	budget := newOutputBudget(maxOutputBytes)

	// Start printer goroutine (always exactly 1)
	g.Go(func() error {
		return c.bufferedPrinter(gctx, outputChan, output, header)
	})

	// Rows are converted by the library's schema, which leaves out the annotations readers must ignore;
	// fileReader.SchemaHandler keeps them as the file stores them.
	rowSchema := fileReader.Schema()

	// Start encoder goroutines (number is determined by concurrency)
	var encodersWg sync.WaitGroup
	encodersWg.Add(concurrency)

	for range concurrency {
		g.Go(func() error {
			defer encodersWg.Done()
			return c.encoder(gctx, rowChan, outputChan, budget, rowSchema, fieldList, unknownCols)
		})
	}

	// Start a producer goroutine to avoid blocking main thread
	g.Go(func() error {
		defer close(rowChan)

		batch := make([]any, c.ReadPageSize)
		for counter := uint64(0); counter < c.Limit; {
			select {
			case <-gctx.Done():
				return gctx.Err()
			default:
			}

			n, err := fileReader.ReadRows(gctx, batch)
			if err != nil {
				return fmt.Errorf("failed to cat: %w", err)
			}
			rows := batch[:n]

			for i := 0; i < len(rows) && counter < c.Limit; i++ {
				if rand.Float32() >= c.SampleRatio {
					continue
				}
				select {
				case rowChan <- rows[i]:
					counter++
				case <-gctx.Done():
					return gctx.Err()
				}
			}
			if n < len(batch) {
				break
			}
		}
		return nil
	})

	// Wait for encoders to complete
	encodersWg.Wait()
	close(outputChan)

	// Wait for all goroutines to complete
	return g.Wait()
}
