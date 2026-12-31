package inspect

import (
	"strings"
	"testing"

	"github.com/parquet-tools/parquet-go/format"

	pio "github.com/hangxie/parquet-tools/io"
)

func TestInspectRowGroupOutOfRange(t *testing.T) {
	parquetReader := &pio.ParquetReader{Footer: &format.FileMetaData{}}
	err := (Cmd{}).inspectRowGroup(parquetReader, 0, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Fatalf("inspectRowGroup() error = %v, want out-of-range error", err)
	}
}
