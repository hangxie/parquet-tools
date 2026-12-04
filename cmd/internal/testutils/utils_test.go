package testutils

import (
	"context"
	"fmt"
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
