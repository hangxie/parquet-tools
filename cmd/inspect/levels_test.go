package inspect

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	pio "github.com/hangxie/parquet-tools/io"
)

func TestInspectRowGroupOutOfRange(t *testing.T) {
	parquetReader := &pio.ParquetReader{Footer: &format.FileMetaData{}}
	err := (Cmd{}).inspectRowGroup(parquetReader, 0, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Fatalf("inspectRowGroup() error = %v, want out-of-range error", err)
	}
}

// The chunk declares 1 value and its data page 21, so its pages are listed with an error.
func TestInspectBrokenColumnChunk(t *testing.T) {
	const (
		uri      = "../../testdata/ARROW-RS-GH-6229-LEVELS.parquet"
		countErr = "page at offset 19: page has 21 values, column chunk has 1 of 1 left"
	)
	type page struct {
		Type      string `json:"type"`
		NumValues int32  `json:"numValues"`
	}
	dictionary, data := page{"DICTIONARY_PAGE", 0}, page{"DATA_PAGE", 21}

	for name, tc := range map[string]struct {
		cmd       Cmd
		wantPages []page
		wantPage  *page
		wantErr   string
	}{
		"file":            {cmd: Cmd{}},
		"row group":       {cmd: Cmd{RowGroup: new(0)}},
		"column chunk":    {cmd: Cmd{RowGroup: new(0), ColumnChunk: new(0)}, wantPages: []page{dictionary, data}, wantErr: countErr},
		"readable page":   {cmd: Cmd{RowGroup: new(0), ColumnChunk: new(0), Page: new(0)}, wantPage: &dictionary, wantErr: countErr},
		"broken page":     {cmd: Cmd{RowGroup: new(0), ColumnChunk: new(0), Page: new(1)}, wantErr: "failed to read page values"},
		"page not listed": {cmd: Cmd{RowGroup: new(0), ColumnChunk: new(0), Page: new(2)}, wantErr: countErr},
	} {
		t.Run(name, func(t *testing.T) {
			tc.cmd.URI = uri
			var err error
			stdout, _ := testutils.CaptureStdoutStderr(func() { err = tc.cmd.Run(context.Background()) })
			if tc.wantErr == "" {
				require.NoError(t, err)
				require.NotEmpty(t, stdout)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			if tc.wantPages == nil && tc.wantPage == nil {
				require.Empty(t, stdout)
				return
			}
			var got struct {
				Pages []page `json:"pages"`
				Page  *page  `json:"page"`
			}
			require.NoError(t, json.Unmarshal([]byte(stdout), &got))
			require.Equal(t, tc.wantPages, got.Pages)
			require.Equal(t, tc.wantPage, got.Page)
		})
	}
}
