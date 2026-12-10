package testutils

import (
	"context"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
)

type contextCommand struct {
	ctx context.Context
}

func (c *contextCommand) Run(ctx context.Context) error {
	c.ctx = ctx
	fmt.Print("output")
	return nil
}

func TestCommandStdoutPassesContext(t *testing.T) {
	cmd := new(contextCommand)

	if got := CommandStdout(t, cmd); got != "output" {
		t.Fatalf("CommandStdout() = %q, want %q", got, "output")
	}
	if cmd.ctx == nil {
		t.Fatal("CommandStdout() passed a nil context")
	}
}

func TestCaptureStdoutStderrRestoresOnEarlyExit(t *testing.T) {
	testCases := map[string]func(){
		// t.FailNow and require.* end the test goroutine this way.
		"goexit": runtime.Goexit,
		"panic":  func() { panic("boom") },
	}
	for name, exit := range testCases {
		t.Run(name, func(t *testing.T) {
			savedStdout, savedStderr := os.Stdout, os.Stderr
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { _ = recover() }()
				_, _ = CaptureStdoutStderr(func() {
					fmt.Print("lost")
					exit()
				})
			}()
			<-done
			if os.Stdout != savedStdout || os.Stderr != savedStderr {
				os.Stdout, os.Stderr = savedStdout, savedStderr
				t.Fatal("stdout or stderr still redirected after the callback exited early")
			}
			if stdout, _ := CaptureStdoutStderr(func() { fmt.Print("next") }); stdout != "next" {
				t.Fatalf("next capture = %q, want %q", stdout, "next")
			}
		})
	}
}

func TestCaptureStdoutStderrLargeOutput(t *testing.T) {
	const outputSize = 2 * 1024 * 1024
	wantStdout := strings.Repeat("o", outputSize)
	wantStderr := strings.Repeat("e", outputSize)

	stdout, stderr := CaptureStdoutStderr(func() {
		_, _ = fmt.Fprint(os.Stdout, wantStdout)
		_, _ = fmt.Fprint(os.Stderr, wantStderr)
	})

	if stdout != wantStdout {
		t.Fatalf("captured stdout length = %d, want %d", len(stdout), len(wantStdout))
	}
	if stderr != wantStderr {
		t.Fatalf("captured stderr length = %d, want %d", len(stderr), len(wantStderr))
	}
}

func TestRawColumns(t *testing.T) {
	columns := RawColumns(t, "../../../testdata/variant-layouts.parquet")
	if len(columns) != 10 {
		t.Fatalf("RawColumns() has %d columns, want 10", len(columns))
	}
	// Row 4 stores VARIANTs that encode null (0x00) where rows 2, 3 and 5 store none.
	testCases := map[string][]string{
		"id": {"r0 d0 1", "r0 d0 2", "r0 d0 3", "r0 d0 4", "r0 d0 5"},
		"optional.value": {
			`r0 d1 "\x02\x01\x00\x00\t\x18\x01\x00\x00\x00\x00\x00\x00\x00"`, "r0 d0 <nil>", "r0 d0 <nil>", `r0 d1 "\x00"`, "r0 d0 <nil>",
		},
		"group.v.value": {
			`r0 d2 "\x02\x01\x00\x00\x17\x03\x02\x00\t\x12\x18\x01\x00\x00\x00\x00\x00\x00\x00\x18\x02\x00\x00\x00\x00\x00\x00\x00"`,
			"r0 d0 <nil>", "r0 d1 <nil>", `r0 d2 "\x00"`, "r0 d0 <nil>",
		},
		"list.list.element.value": {
			`r0 d3 "\x02\x01\x00\x00\t\x18\x01\x00\x00\x00\x00\x00\x00\x00"`, `r1 d3 "\x05s"`, "r1 d2 <nil>",
			"r0 d0 <nil>", "r0 d1 <nil>", "r0 d2 <nil>", `r1 d3 "\x00"`, "r0 d0 <nil>",
		},
		"map.key_value.value.value": {
			`r0 d3 "\x02\x01\x00\x00\x01\x04"`, "r0 d0 <nil>", "r0 d1 <nil>", `r0 d3 "\x00"`, "r0 d2 <nil>",
		},
	}
	for path, want := range testCases {
		t.Run(path, func(t *testing.T) {
			if got := columns[path]; !slices.Equal(got, want) {
				t.Fatalf("RawColumns()[%q] = %q, want %q", path, got, want)
			}
		})
	}
}

func TestChunkPathMismatches(t *testing.T) {
	testCases := map[string][]string{
		"good.parquet":            nil,
		"list-map-layout.parquet": nil,
		"corrupt-column-path.parquet": {
			"row group 1 column 1 stores [shoeWname] for leaf [shoe_name]",
		},
		"swapped-column-paths.parquet": {
			"row group 1 column 0 stores [shoe_name] for leaf [shoe_brand]",
			"row group 1 column 1 stores [shoe_brand] for leaf [shoe_name]",
		},
	}
	for name, want := range testCases {
		t.Run(name, func(t *testing.T) {
			if got := ChunkPathMismatches(t, "../../../testdata/"+name); !slices.Equal(got, want) {
				t.Fatalf("ChunkPathMismatches() = %q, want %q", got, want)
			}
		})
	}
}

func TestTimeAnnotations(t *testing.T) {
	testCases := map[string]map[string]string{
		"good.parquet": {},
		"legacy-time-types.parquet": {
			"timestamp_millis": "TIMESTAMP_MILLIS / none",
			"timestamp_micros": "TIMESTAMP_MICROS / none",
			"time_millis":      "TIME_MILLIS / none",
			"time_micros":      "TIME_MICROS / none",
		},
		"all-types.parquet": {
			"TimeMillis":       "TIME_MILLIS / TIME(MILLIS, local)",
			"TimeMillis2":      "TIME_MILLIS / TIME(MILLIS, UTC)",
			"TimeMicros":       "TIME_MICROS / TIME(MICROS, local)",
			"TimeMicros2":      "TIME_MICROS / TIME(MICROS, local)",
			"TimeNanos2":       "none / TIME(NANOS, local)",
			"TimestampMillis":  "TIMESTAMP_MILLIS / TIMESTAMP(MILLIS, local)",
			"TimestampMillis2": "TIMESTAMP_MILLIS / TIMESTAMP(MILLIS, UTC)",
			"TimestampMicros":  "TIMESTAMP_MICROS / TIMESTAMP(MICROS, local)",
			"TimestampMicros2": "TIMESTAMP_MICROS / TIMESTAMP(MICROS, local)",
			"TimestampNanos2":  "none / TIMESTAMP(NANOS, local)",
		},
	}
	for name, want := range testCases {
		t.Run(name, func(t *testing.T) {
			if got := TimeAnnotations(t, "../../../testdata/"+name); !maps.Equal(got, want) {
				t.Fatalf("TimeAnnotations() = %q, want %q", got, want)
			}
		})
	}
}
