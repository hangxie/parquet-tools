package importcmd

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	pio "github.com/hangxie/parquet-tools/io"
)

const jsonIDSchema = `{"Tag": "name=parquet_go_root", "Fields": [{"Tag": "name=id, type=INT64"}]}`

func jsonlIDCmd(t *testing.T, lines []string) Cmd {
	t.Helper()
	dir := t.TempDir()
	schemaPath, sourcePath := filepath.Join(dir, "schema.json"), filepath.Join(dir, "source.jsonl")
	require.NoError(t, os.WriteFile(schemaPath, []byte(jsonIDSchema), 0o600))
	require.NoError(t, os.WriteFile(sourcePath, []byte(strings.Join(lines, "\n")+"\n"), 0o600))
	return Cmd{Format: "jsonl", Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
}

func jsonArrayIDCmd(t *testing.T, records []string) Cmd {
	t.Helper()
	dir := t.TempDir()
	schemaPath, sourcePath := filepath.Join(dir, "schema.json"), filepath.Join(dir, "source.json")
	require.NoError(t, os.WriteFile(schemaPath, []byte(jsonIDSchema), 0o600))
	require.NoError(t, os.WriteFile(sourcePath, []byte("["+strings.Join(records, ",")+"]"), 0o600))
	return Cmd{Format: "json", Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
}

func jsonIDLines(n int) []string {
	lines := make([]string, n)
	for i := range lines {
		lines[i] = fmt.Sprintf(`{"id": %d}`, i)
	}
	return lines
}

func requireJSONIDs(t *testing.T, uri string, n int) {
	t.Helper()
	rows := roundTripRows(t, roundTripCat(t, uri))
	require.Len(t, rows, n)
	for i, row := range rows {
		require.Equal(t, json.Number(strconv.Itoa(i)), row["id"], "row %d", i)
	}
}

func TestCmdJSONLBadLine(t *testing.T) {
	testCases := map[string]struct {
		line   string
		errMsg string
	}{
		"second-object": {line: `{"id": 3}{"id": 4}`, errMsg: `invalid JSON string: {"id": 3}{"id": 4}`},
		"trailing-text": {line: `{"id": 3} trailing`, errMsg: `invalid JSON string: {"id": 3} trailing`},
		"truncated":     {line: `{"id": 3`, errMsg: `invalid JSON string: {"id": 3`},
		"array":         {line: `[1, 2]`, errMsg: "invalid JSON string: [1, 2]"},
		"empty":         {line: "", errMsg: "invalid JSON string: "},
		"wrong-type":    {line: `{"id": "3"}`, errMsg: "failed to write to parquet file: row 1: "},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cmd := jsonlIDCmd(t, []string{`{"id": 1}`, tc.line, `{"id": 2}`})
			require.ErrorContains(t, cmd.Run(context.Background()), tc.errMsg)
		})
	}
}

func TestCmdJSONLBatches(t *testing.T) {
	t.Run("rows-keep-order", func(t *testing.T) {
		n := 2*jsonBatchRows + 3
		cmd := jsonlIDCmd(t, jsonIDLines(n))
		require.NoError(t, cmd.Run(context.Background()))
		requireJSONIDs(t, cmd.URI, n)
	})
	t.Run("byte-limit", func(t *testing.T) {
		lines := jsonIDLines(4)
		padding := strings.Repeat(" ", jsonBatchBytes/3)
		for i := range lines {
			lines[i] = strings.Replace(lines[i], "}", padding+"}", 1)
		}
		cmd := jsonlIDCmd(t, lines)
		require.NoError(t, cmd.Run(context.Background()))
		requireJSONIDs(t, cmd.URI, len(lines))
	})

	testCases := map[string]struct {
		bad         map[int]string
		maxLineSize int
		errMsg      string
	}{
		"later-batch":    {bad: map[int]string{jsonBatchRows + 5: `{"id": "x"}`}, errMsg: fmt.Sprintf("row %d: ", jsonBatchRows+5)},
		"first-in-order": {bad: map[int]string{5: `{"id": "x"}`, 9: `{"id": 3`}, errMsg: "row 5: "},
		// An earlier rejected row is reported before a later line that is too long.
		"before-long-line": {bad: map[int]string{3: `{"id": "x"}`, 7: strings.Repeat(" ", 100)}, maxLineSize: 64, errMsg: "row 3: "},
	}
	t.Run("write-error", func(t *testing.T) {
		writer, err := pio.NewJSONWriter(context.Background(), filepath.Join(t.TempDir(), "out.parquet"), pio.WriteOption{}, jsonIDSchema)
		require.NoError(t, err)
		defer pio.AbortWrite(writer)
		batch := newJSONBatch(writer)
		batch.add([]byte(`{"id": 1}`))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err = batch.flush(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorContains(t, err, "failed to write to parquet file")
	})
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			lines := jsonIDLines(2*jsonBatchRows + 3)
			for i, line := range tc.bad {
				lines[i] = line
			}
			cmd := jsonlIDCmd(t, lines)
			cmd.JSONLMaxLineSize = tc.maxLineSize
			require.ErrorContains(t, cmd.Run(context.Background()), tc.errMsg)
		})
	}
}

func TestCmdJSONBatches(t *testing.T) {
	t.Run("empty-array", func(t *testing.T) {
		cmd := jsonArrayIDCmd(t, nil)
		require.NoError(t, cmd.Run(context.Background()))
		requireJSONIDs(t, cmd.URI, 0)
	})
	t.Run("rows-keep-order", func(t *testing.T) {
		n := 2*jsonBatchRows + 3
		cmd := jsonArrayIDCmd(t, jsonIDLines(n))
		require.NoError(t, cmd.Run(context.Background()))
		requireJSONIDs(t, cmd.URI, n)
	})
	t.Run("byte-limit", func(t *testing.T) {
		records := jsonIDLines(4)
		padding := strings.Repeat(" ", jsonBatchBytes/3)
		for i := range records {
			records[i] = strings.Replace(records[i], "}", padding+"}", 1)
		}
		cmd := jsonArrayIDCmd(t, records)
		require.NoError(t, cmd.Run(context.Background()))
		requireJSONIDs(t, cmd.URI, len(records))
	})
	t.Run("oversized-record", func(t *testing.T) {
		records := []string{
			`{"id": 0` + strings.Repeat(" ", jsonBatchBytes+1) + `}`,
			`{"id": 1}`,
		}
		cmd := jsonArrayIDCmd(t, records)
		require.NoError(t, cmd.Run(context.Background()))
		requireJSONIDs(t, cmd.URI, 2)
	})
	t.Run("write-error", func(t *testing.T) {
		writer, err := pio.NewJSONWriter(context.Background(), filepath.Join(t.TempDir(), "out.parquet"), pio.WriteOption{}, jsonIDSchema)
		require.NoError(t, err)
		defer pio.AbortWrite(writer)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err = writeJSONRecords(ctx, writer, []json.RawMessage{json.RawMessage(`{"id": 1}`)})
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorContains(t, err, "failed to write to parquet file")
	})

	testCases := map[string]struct {
		bad    map[int]string
		errMsg string
	}{
		"later-batch":    {bad: map[int]string{jsonBatchRows + 5: `{"id": "x"}`}, errMsg: fmt.Sprintf("failed to write to parquet file: row %d: ", jsonBatchRows+5)},
		"first-in-order": {bad: map[int]string{5: `{"id": "x"}`, 9: `[1, 2]`}, errMsg: "failed to write to parquet file: row 5: "},
		"non-object":     {bad: map[int]string{1: `[1, 2]`}, errMsg: "failed to write to parquet file: row 1: "},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			records := jsonIDLines(2*jsonBatchRows + 3)
			for i, rec := range tc.bad {
				records[i] = rec
			}
			cmd := jsonArrayIDCmd(t, records)
			require.ErrorContains(t, cmd.Run(context.Background()), tc.errMsg)
		})
	}
}
