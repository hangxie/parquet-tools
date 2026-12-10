package testutils

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/reader"
	"github.com/hangxie/parquet-go/v3/source/local"

	pio "github.com/hangxie/parquet-tools/io"
	pschema "github.com/hangxie/parquet-tools/schema"
)

var stdCaptureMutex sync.Mutex

type runnableCommand interface {
	Run(context.Context) error
}

// HasSameSchema compares the logical schema of two parquet files using structural
// tree comparison. An optional CompareOption can be provided to control which
// writer directives (encoding, compression, etc.) are included in the comparison;
// by default all directives are ignored.
func HasSameSchema(file1, file2 string, opts ...pschema.CompareOption) bool {
	var option pschema.CompareOption
	if len(opts) > 0 {
		option = opts[0]
	}
	buildTree := func(file string) *pschema.SchemaNode {
		pr, err := pio.NewParquetFileReader(context.Background(), file, pio.ReadOption{})
		if err != nil {
			return nil
		}
		defer func() { _ = pr.PFile.Close() }()
		tree, err := pschema.NewSchemaTree(context.Background(), pr, pschema.SchemaOption{})
		if err != nil {
			return nil
		}
		return tree
	}

	tree1 := buildTree(file1)
	tree2 := buildTree(file2)
	if tree1 == nil || tree2 == nil {
		return false
	}
	return tree1.IsCompatible(tree2, option)
}

// CaptureStdoutStderr - thread-safe version using mutex
func CaptureStdoutStderr(f func()) (string, string) {
	stdCaptureMutex.Lock()
	defer stdCaptureMutex.Unlock()

	savedStdout := os.Stdout
	savedStderr := os.Stderr

	rOut, wOut, _ := os.Pipe()
	rErr, wErr, _ := os.Pipe()
	os.Stdout = wOut
	os.Stderr = wErr
	// Deferred, so the real streams come back even when f calls t.FailNow or panics.
	defer func() {
		os.Stdout = savedStdout
		os.Stderr = savedStderr
		_ = wOut.Close()
		_ = wErr.Close()
		_ = rOut.Close()
		_ = rErr.Close()
	}()

	stdoutChan := make(chan []byte, 1)
	stderrChan := make(chan []byte, 1)
	go func() {
		stdout, _ := io.ReadAll(rOut)
		stdoutChan <- stdout
	}()
	go func() {
		stderr, _ := io.ReadAll(rErr)
		stderrChan <- stderr
	}()

	f()
	_ = wOut.Close()
	_ = wErr.Close()
	return string(<-stdoutChan), string(<-stderrChan)
}

func CommandStdout(t *testing.T, cmd runnableCommand) string {
	t.Helper()

	stdout, _ := CaptureStdoutStderr(func() {
		if err := cmd.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	return stdout
}

// ChunkPathMismatches lists every column chunk whose stored path is not the schema leaf at its position.
func ChunkPathMismatches(t *testing.T, fileName string) []string {
	t.Helper()

	pr := openAsStored(t, fileName)
	leaves := schemaLeafPaths(pr.Footer.Schema)
	var mismatches []string
	for rg, rowGroup := range pr.Footer.RowGroups {
		if len(rowGroup.Columns) != len(leaves) {
			mismatches = append(mismatches, fmt.Sprintf("row group %d has %d column chunks for %d leaves", rg, len(rowGroup.Columns), len(leaves)))
			continue
		}
		for i, column := range rowGroup.Columns {
			if stored := column.GetMetaData().GetPathInSchema(); !slices.Equal(stored, leaves[i]) {
				mismatches = append(mismatches, fmt.Sprintf("row group %d column %d stores %v for leaf %v", rg, i, stored, leaves[i]))
			}
		}
	}
	return mismatches
}

// TimeAnnotations describes every TIME or TIMESTAMP column by name as "<converted type> / <logical type>",
// with "none" for a missing one, so a test pins the unit and UTC adjustment a writer gave each column.
func TimeAnnotations(t *testing.T, fileName string) map[string]string {
	t.Helper()

	annotations := map[string]string{}
	for _, element := range openAsStored(t, fileName).Footer.Schema {
		converted := "none"
		if element.IsSetConvertedType() {
			switch ct := element.GetConvertedType(); ct {
			case parquet.ConvertedType_TIME_MILLIS, parquet.ConvertedType_TIME_MICROS,
				parquet.ConvertedType_TIMESTAMP_MILLIS, parquet.ConvertedType_TIMESTAMP_MICROS:
				converted = ct.String()
			}
		}
		logical := "none"
		if lt := element.GetLogicalType(); lt != nil {
			switch {
			case lt.IsSetTIME():
				logical = fmt.Sprintf("TIME(%s, %s)", timeUnitName(lt.TIME.Unit), utcName(lt.TIME.IsAdjustedToUTC))
			case lt.IsSetTIMESTAMP():
				logical = fmt.Sprintf("TIMESTAMP(%s, %s)", timeUnitName(lt.TIMESTAMP.Unit), utcName(lt.TIMESTAMP.IsAdjustedToUTC))
			}
		}
		if converted != "none" || logical != "none" {
			annotations[element.GetName()] = converted + " / " + logical
		}
	}
	return annotations
}

// LegacyTimeTypesWritten is TimeAnnotations of legacy-time-types.parquet once a command rewrites it:
// each converted type beside a UTC-adjusted logical type of its unit.
var LegacyTimeTypesWritten = map[string]string{
	"timestamp_millis": "TIMESTAMP_MILLIS / TIMESTAMP(MILLIS, UTC)",
	"timestamp_micros": "TIMESTAMP_MICROS / TIMESTAMP(MICROS, UTC)",
	"time_millis":      "TIME_MILLIS / TIME(MILLIS, UTC)",
	"time_micros":      "TIME_MICROS / TIME(MICROS, UTC)",
}

func timeUnitName(unit *parquet.TimeUnit) string {
	switch {
	case unit == nil:
		return "no unit"
	case unit.IsSetMILLIS():
		return "MILLIS"
	case unit.IsSetMICROS():
		return "MICROS"
	case unit.IsSetNANOS():
		return "NANOS"
	}
	return "unknown unit"
}

func utcName(adjusted bool) string {
	if adjusted {
		return "UTC"
	}
	return "local"
}

// schemaLeafPaths lists the path of every leaf in a flattened schema, in order.
func schemaLeafPaths(schema []*parquet.SchemaElement) [][]string {
	var paths [][]string
	next := 1
	var walk func(parent []string, children int32)
	walk = func(parent []string, children int32) {
		for range children {
			element := schema[next]
			next++
			path := append(slices.Clone(parent), element.GetName())
			if element.IsSetNumChildren() {
				walk(path, element.GetNumChildren())
			} else {
				paths = append(paths, path)
			}
		}
	}
	if len(schema) > 0 {
		walk(nil, schema[0].GetNumChildren())
	}
	return paths
}

func ParquetFooterMagic(t *testing.T, fileName string) string {
	t.Helper()

	data, err := os.ReadFile(fileName)
	if err != nil {
		t.Fatal("cannot load parquet file:", fileName, "because of:", err.Error())
	}
	if len(data) < 4 {
		t.Fatal("parquet file is too short:", fileName)
	}
	return string(data[len(data)-4:])
}

// LoadExpected
func LoadExpected(t *testing.T, fileName string) string {
	buf, err := os.ReadFile(fileName)
	if err != nil {
		t.Fatal("cannot load golden file:", fileName, "because of:", err.Error())
	}
	if !strings.HasSuffix(fileName, ".json") && !strings.HasSuffix(fileName, ".jsonl") {
		return string(buf)
	}

	// JSON and JSONL golden files are formatted by jq
	var result strings.Builder
	var currentBuf []byte
	for line := range bytes.SplitSeq(buf, []byte("\n")) {
		// in jq format, if the first character is not space than it's
		// start (when currentBuf is empty) or end of an object (when
		// currentBuf is not empty)
		endOfObject := len(line) > 0 && line[0] != ' ' && len(currentBuf) != 0
		currentBuf = append(currentBuf, line...)
		if endOfObject {
			dst := new(bytes.Buffer)
			if err := json.Compact(dst, currentBuf); err != nil {
				t.Fatal("cannot parse golden file:", fileName, "because of:", err.Error())
			}
			result.WriteString(dst.String() + "\n")
			currentBuf = []byte{}
		}
	}
	return result.String()
}

// RawColumns lists, per leaf path, every stored entry as its repetition level, definition level and value.
func RawColumns(t *testing.T, fileName string) map[string][]string {
	t.Helper()

	pr := openAsStored(t, fileName)
	columns := map[string][]string{}
	for i, path := range schemaLeafPaths(pr.Footer.Schema) {
		values, rls, dls, err := pr.ReadColumnByIndexWithContext(t.Context(), int64(i), pr.GetNumRows())
		if err != nil {
			t.Fatal("cannot read column:", strings.Join(path, "."), "because of:", err.Error())
		}
		entries := make([]string, len(values))
		for j, value := range values {
			entries[j] = fmt.Sprintf("r%d d%d %#v", rls[j], dls[j], value)
		}
		columns[strings.Join(path, ".")] = entries
	}
	return columns
}

// openAsStored opens fileName without parquet-tools' reader, which renames the footer schema to Go names and
// replaces stored chunk paths with positional ones, and closes it when the test ends.
func openAsStored(t *testing.T, fileName string) *reader.ParquetReader {
	t.Helper()

	src, err := local.NewLocalFileReader(fileName)
	if err != nil {
		t.Fatal("cannot open parquet file:", fileName, "because of:", err.Error())
	}
	pr, err := reader.NewParquetReaderWithContext(t.Context(), src, nil)
	if err != nil {
		_ = src.Close()
		t.Fatal("cannot read parquet footer:", fileName, "because of:", err.Error())
	}
	t.Cleanup(func() {
		_ = pr.ReadStopWithContext(context.Background())
		_ = src.Close()
	})
	return pr
}
