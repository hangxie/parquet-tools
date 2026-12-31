package size

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/internal/testutils"

	pio "github.com/hangxie/parquet-tools/io"
)

var (
	encFooterKey = new("MDEyMzQ1Njc4OTAxMjM0NQ==")
	encDoubleKey = "MTIzNDU2Nzg5MDEyMzQ1MA=="
	encFloatKey  = "MTIzNDU2Nzg5MDEyMzQ1MQ=="
	encAADPrefix = new("dGVzdGVy")
	encWrongKey  = "d3Jvbmd3cm9uZ3dyb25nMQ=="
)

func TestCmd(t *testing.T) {
	// Page sizes and footer lengths vary with the writer version.
	const path = "../../testdata/good.parquet"
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	footer := binary.LittleEndian.Uint32(data[len(data)-8:])
	var expected struct {
		FileInfo struct {
			CompressedSize   int64
			UncompressedSize int64
		}
	}
	golden := testutils.LoadExpected(t, "../../testdata/golden/inspect-good-file.json")
	require.NoError(t, json.Unmarshal([]byte(golden), &expected))
	raw, uncompressed := expected.FileInfo.CompressedSize, expected.FileInfo.UncompressedSize
	rOpt := pio.ReadOption{}
	testCases := map[string]struct {
		cmd    Cmd
		stdout string
		errMsg string
	}{
		// error cases
		"non-existent-file": {
			cmd:    Cmd{URI: "file/does/not/exist"},
			errMsg: "no such file or directory",
		},
		"invalid-query": {
			cmd:    Cmd{Query: "invalid", URI: path},
			errMsg: "unknown query type",
		},
		"encrypted-no-key": {
			cmd:    Cmd{Query: "raw", URI: "../../testdata/encrypted-footer.parquet"},
			errMsg: "decryption key required for footer",
		},
		"encrypted-wrong-key": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: &encWrongKey}, Query: "raw", URI: "../../testdata/encrypted-footer.parquet"},
			errMsg: "decrypt",
		},
		// Mixed plaintext/encrypted: size only needs structural metadata, so a footer
		// key alone — or no keys at all — works even when column keys are missing.
		"encrypted-footer-only-mixed": {
			cmd:    Cmd{ReadOption: pio.ReadOption{FooterKey: encFooterKey}, Query: "raw", URI: "../../testdata/encrypted-columns.parquet"},
			stdout: "3129\n",
		},
		"encrypted-no-keys-mixed": {
			cmd:    Cmd{ReadOption: pio.ReadOption{}, Query: "raw", URI: "../../testdata/encrypted-columns.parquet"},
			stdout: "3129\n",
		},
		// good cases
		"raw": {
			cmd:    Cmd{ReadOption: rOpt, Query: "raw", JSON: false, URI: path},
			stdout: fmt.Sprintln(raw),
		},
		"raw-json": {
			cmd:    Cmd{ReadOption: rOpt, Query: "raw", JSON: true, URI: path},
			stdout: fmt.Sprintf(`{"Raw":%d}`+"\n", raw),
		},
		"uncompressed": {
			cmd:    Cmd{ReadOption: rOpt, Query: "uncompressed", JSON: false, URI: path},
			stdout: fmt.Sprintln(uncompressed),
		},
		"uncompressed-json": {
			cmd:    Cmd{ReadOption: rOpt, Query: "uncompressed", JSON: true, URI: path},
			stdout: fmt.Sprintf(`{"Uncompressed":%d}`+"\n", uncompressed),
		},
		"footer": {
			cmd:    Cmd{ReadOption: rOpt, Query: "footer", JSON: false, URI: path},
			stdout: fmt.Sprintln(footer),
		},
		"footer-json": {
			cmd:    Cmd{ReadOption: rOpt, Query: "footer", JSON: true, URI: path},
			stdout: fmt.Sprintf(`{"Footer":%d}`+"\n", footer),
		},
		"all": {
			cmd:    Cmd{ReadOption: rOpt, Query: "all", JSON: false, URI: path},
			stdout: fmt.Sprintln(raw, uncompressed, footer),
		},
		"all-json": {
			cmd:    Cmd{ReadOption: rOpt, Query: "all", JSON: true, URI: path},
			stdout: fmt.Sprintf(`{"Raw":%d,"Uncompressed":%d,"Footer":%d}`+"\n", raw, uncompressed, footer),
		},
		// The column's physical type is -7, which the format does not define.
		"unknown-physical-type": {
			cmd:    Cmd{ReadOption: rOpt, Query: "all", URI: "../../testdata/PARQUET-1481.parquet"},
			stdout: "205 321 154\n",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			if tc.errMsg == "" {
				t.Parallel()
			}
			if tc.errMsg != "" {
				err := tc.cmd.Run(context.Background())
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errMsg)
			} else {
				stdout, stderr := testutils.CaptureStdoutStderr(func() {
					require.NoError(t, tc.cmd.Run(context.Background()))
				})
				require.Equal(t, tc.stdout, stdout)
				require.Equal(t, "", stderr)
			}
		})
	}
}

func TestCmdEncrypted(t *testing.T) {
	encReadOption := pio.ReadOption{
		FooterKey:  encFooterKey,
		ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey},
	}
	testCases := map[string]Cmd{
		"footer": {
			ReadOption: encReadOption,
			Query:      "raw",
			URI:        "../../testdata/encrypted-footer.parquet",
		},
		"columns": {
			ReadOption: encReadOption,
			Query:      "raw",
			URI:        "../../testdata/encrypted-columns.parquet",
		},
		"uniform": {
			ReadOption: pio.ReadOption{FooterKey: encFooterKey},
			Query:      "raw",
			URI:        "../../testdata/uniform-encryption.parquet",
		},
		"aad": {
			ReadOption: pio.ReadOption{
				FooterKey:  encFooterKey,
				ColumnKeys: []string{"double_field=" + encDoubleKey, "float_field=" + encFloatKey},
				AADPrefix:  encAADPrefix,
			},
			Query: "raw",
			URI:   "../../testdata/encrypted-aad.parquet",
		},
	}

	for name, cmd := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stdout, stderr := testutils.CaptureStdoutStderr(func() {
				require.NoError(t, cmd.Run(context.Background()))
			})
			require.NotEmpty(t, stdout)
			require.Equal(t, "", stderr)
		})
	}
}

func BenchmarkSizeCmd(b *testing.B) {
	savedStdout, savedStderr := os.Stdout, os.Stderr
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0o666)
	if err != nil {
		b.Fatal(err)
	}
	os.Stdout = devNull
	defer func() {
		os.Stdout, os.Stderr = savedStdout, savedStderr
		_ = devNull.Close()
	}()

	cmd := Cmd{
		ReadOption: pio.ReadOption{},
		Query:      "all",
		URI:        "../../build/benchmark.parquet",
	}

	// Warm up the Go runtime before actual benchmark
	for range 10 {
		_ = cmd.Run(context.Background())
	}

	b.Run("default", func(b *testing.B) {
		for b.Loop() {
			require.NoError(b, cmd.Run(context.Background()))
		}
	})
}
