package version

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/parquet-tools/parquet-go"

	"github.com/stretchr/testify/require"

	"github.com/hangxie/parquet-tools/cmd/internal/testutils"
	"github.com/hangxie/parquet-tools/internal/buildinfo"
)

func TestCmd(t *testing.T) {
	testCases := map[string]struct {
		cmd    Cmd
		stdout string
	}{
		"plain": {
			cmd:    Cmd{JSON: false, All: false, BuildTime: false, Source: false},
			stdout: "v1.2.3\n",
		},
		"plain-with-build": {
			cmd:    Cmd{JSON: false, All: false, BuildTime: true, Source: false},
			stdout: "v1.2.3\ntoday\n",
		},
		"plain-with-source": {
			cmd:    Cmd{JSON: false, All: false, BuildTime: false, Source: true},
			stdout: "v1.2.3\nUT\n",
		},
		"plain-with-all": {
			cmd:    Cmd{JSON: false, All: true, BuildTime: false, Source: false},
			stdout: "v1.2.3\ntoday\nUT\n",
		},
		"json": {
			cmd:    Cmd{JSON: true, All: false, BuildTime: false, Source: false},
			stdout: `{"Version":"v1.2.3"}` + "\n",
		},
		"json-with-build": {
			cmd:    Cmd{JSON: true, All: false, BuildTime: true, Source: false},
			stdout: `{"Version":"v1.2.3","BuildTime":"today"}` + "\n",
		},
		"json-with-source": {
			cmd:    Cmd{JSON: true, All: false, BuildTime: false, Source: true},
			stdout: `{"Version":"v1.2.3","Source":"UT"}` + "\n",
		},
		"json-with-all": {
			cmd:    Cmd{JSON: true, All: true, BuildTime: false, Source: false},
			stdout: `{"Version":"v1.2.3","BuildTime":"today","Source":"UT"}` + "\n",
		},
	}

	originalVersion, originalBuild, originalSource := buildinfo.Version, build, source
	t.Cleanup(func() { buildinfo.Version, build, source = originalVersion, originalBuild, originalSource })
	buildinfo.Version = "v1.2.3"
	build = "today"
	source = "UT"

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stdout, stderr := testutils.CaptureStdoutStderr(func() {
				require.Nil(t, tc.cmd.Run(context.Background()))
			})
			require.Equal(t, tc.stdout, stdout)
			require.Equal(t, "", stderr)
		})
	}
}

func BenchmarkVersionCmd(b *testing.B) {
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
		All: true,
	}
	b.Run("default", func(b *testing.B) {
		for b.Loop() {
			require.NoError(b, cmd.Run(context.Background()))
		}
	})
}

func TestHomebrewLinkerFlags(t *testing.T) {
	const pkg = "github.com/hangxie/parquet-tools/cmd/version"
	const flags = "-X " + pkg + ".version=v1.2.3 -X " + pkg + ".build=2026-01-02T03:04:05Z -X " + pkg + ".source=Homebrew"
	dir := t.TempDir()
	binary := filepath.Join(dir, "parquet-tools")
	output, err := exec.CommandContext(t.Context(), "go", "build", "-trimpath", "-buildvcs=false", "-ldflags", flags, "-o", binary, "../..").CombinedOutput()
	require.NoError(t, err, "%s", output)
	output, err = exec.CommandContext(t.Context(), binary, "version", "--all").CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Equal(t, "v1.2.3\n2026-01-02T03:04:05Z\nHomebrew\n", string(output))

	path := filepath.Join(dir, "out.parquet")
	output, err = exec.CommandContext(t.Context(), binary, "transcode", "-s", "../../testdata/good.parquet", path).CombinedOutput()
	require.NoError(t, err, "%s", output)
	r, err := parquet.OpenColumnFile(t.Context(), path)
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	require.Contains(t, r.Footer().GetCreatedBy(), " v1.2.3 parquet "+buildinfo.ParquetVersion)
}
