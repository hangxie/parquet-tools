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

// importRow imports one row of values into fields, each named by its leading name=, and returns the output file.
func importRow(t *testing.T, format string, fields []string, values ...string) (string, error) {
	t.Helper()
	dir := t.TempDir()
	var schema, source string
	switch format {
	case "csv":
		schema = strings.Join(fields, "\n")
		source = strings.Join(values, ",") + "\n"
	default:
		schema = `{"Tag":"name=root","Fields":[{"Tag":"` + strings.Join(fields, `"},{"Tag":"`) + `"}]}`
		properties := make([]string, len(fields))
		for i, field := range fields {
			name := strings.TrimPrefix(strings.SplitN(field, ",", 2)[0], "name=")
			properties[i] = fmt.Sprintf("%q:%q", name, values[i])
		}
		source = "{" + strings.Join(properties, ",") + "}"
		if format == "json" {
			source = "[" + source + "]"
		}
	}
	schemaPath, sourcePath := filepath.Join(dir, "schema"), filepath.Join(dir, "source."+format)
	require.NoError(t, os.WriteFile(schemaPath, []byte(schema), 0o600))
	require.NoError(t, os.WriteFile(sourcePath, []byte(source), 0o600))
	cmd := Cmd{Format: format, Schema: schemaPath, Source: sourcePath, URI: filepath.Join(dir, "output.parquet")}
	return cmd.URI, cmd.Run(context.Background())
}

// importTimestamps imports one row of Local and Utc values and returns the cat output or the import error.
func importTimestamps(t *testing.T, format, local, utc string) (string, error) {
	t.Helper()
	uri, err := importRow(t, format, timestampFields, local, utc)
	if err != nil {
		return "", err
	}
	return testutils.CommandStdout(t, importTestCatCmd(uri, pio.ReadOption{})), nil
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

// A converted type alone stands for a UTC-adjusted value; up to v1.58.4 import wrote it as local.
func TestCmdLegacyTimeTags(t *testing.T) {
	fields := []string{
		"name=Ts, type=INT64, convertedtype=TIMESTAMP_MILLIS",
		"name=Tm, type=INT32, convertedtype=TIME_MILLIS",
	}
	testCases := map[string]struct {
		ts, tm string
		want   string
	}{
		"offset":  {ts: "2023-07-01T00:00:00-07:00", tm: "10:30:00.123", want: `[{"Ts":"2023-07-01T07:00:00.000Z","Tm":"10:30:00.123"}]`},
		"no-zone": {ts: "2023-07-01T00:00:00", tm: "10:30:00.123", want: `[{"Ts":"2023-07-01T00:00:00.000Z","Tm":"10:30:00.123"}]`},
	}
	for name, tc := range testCases {
		for _, format := range []string{"json", "jsonl", "csv"} {
			t.Run(name+"/"+format, func(t *testing.T) {
				uri, err := importRow(t, format, fields, tc.ts, tc.tm)
				require.NoError(t, err)
				require.JSONEq(t, tc.want, testutils.CommandStdout(t, importTestCatCmd(uri, pio.ReadOption{})))
				require.Equal(t, map[string]string{
					"Ts": "TIMESTAMP_MILLIS / TIMESTAMP(MILLIS, UTC)",
					"Tm": "TIME_MILLIS / TIME(MILLIS, UTC)",
				}, testutils.TimeAnnotations(t, uri))
			})
		}
	}
}
