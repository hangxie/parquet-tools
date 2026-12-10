package importcmd

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	pio "github.com/hangxie/parquet-tools/io"
)

var timestampFields = []string{
	"name=Local, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=MILLIS",
	"name=Utc, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS",
}

// importTimestamps imports one row of Local and Utc values and returns the cat output or the import error.
func importTimestamps(t *testing.T, format, local, utc string) (string, error) {
	t.Helper()
	dir := t.TempDir()
	var schema, source string
	switch format {
	case "csv":
		schema = strings.Join(timestampFields, "\n")
		source = local + "," + utc + "\n"
	default:
		schema = `{"Tag":"name=root","Fields":[{"Tag":"` + strings.Join(timestampFields, `"},{"Tag":"`) + `"}]}`
		source = fmt.Sprintf(`{"Local":%q,"Utc":%q}`, local, utc)
		if format == "json" {
			source = "[" + source + "]"
		}
	}
	schemaPath, sourcePath := filepath.Join(dir, "schema"), filepath.Join(dir, "source."+format)
	require.NoError(t, os.WriteFile(schemaPath, []byte(schema), 0o600))
	require.NoError(t, os.WriteFile(sourcePath, []byte(source), 0o600))
	cmd := Cmd{Format: format, Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
	if err := cmd.Run(context.Background()); err != nil {
		return "", err
	}
	return testutils.CommandStdout(t, importTestCatCmd(cmd.URI, pio.ReadOption{})), nil
}

func TestCmdTimestampWallClock(t *testing.T) {
	testCases := map[string]struct {
		local, utc string
		want       string
		errMsg     string
	}{
		// A local column keeps the wall-clock fields and drops the offset; a UTC column converts.
		"offset": {
			local: "2023-07-01T00:00:00-07:00",
			utc:   "2023-07-01T00:00:00-07:00",
			want:  `[{"Local":"2023-07-01T00:00:00.000","Utc":"2023-07-01T07:00:00.000Z"}]`,
		},
		"utc": {
			local: "2023-07-01T00:00:00Z",
			utc:   "2023-07-01T00:00:00Z",
			want:  `[{"Local":"2023-07-01T00:00:00.000","Utc":"2023-07-01T00:00:00.000Z"}]`,
		},
		// cat prints local timestamps without a zone, so import must take them back.
		"no-zone-local": {
			local: "2023-07-01T00:00:00.123",
			utc:   "2023-07-01T00:00:00.123Z",
			want:  `[{"Local":"2023-07-01T00:00:00.123","Utc":"2023-07-01T00:00:00.123Z"}]`,
		},
		// A UTC-adjusted column takes input without a zone as UTC.
		"no-zone-utc": {
			local: "2023-07-01T00:00:00",
			utc:   "2023-07-01T00:00:00",
			want:  `[{"Local":"2023-07-01T00:00:00.000","Utc":"2023-07-01T00:00:00.000Z"}]`,
		},
		"not-rfc3339": {
			local:  "2023-07-01 00:00:00",
			utc:    "2023-07-01 00:00:00",
			errMsg: `parse TIMESTAMP_MILLIS "2023-07-01 00:00:00"`,
		},
	}
	for name, tc := range testCases {
		for _, format := range []string{"json", "jsonl", "csv"} {
			t.Run(name+"/"+format, func(t *testing.T) {
				got, err := importTimestamps(t, format, tc.local, tc.utc)
				if tc.errMsg != "" {
					require.ErrorContains(t, err, tc.errMsg)
					return
				}
				require.NoError(t, err)
				require.JSONEq(t, tc.want, got)
			})
		}
	}
}
