package testutils

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"strings"
	"sync"
	"testing"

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
