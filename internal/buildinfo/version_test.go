package buildinfo

import (
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVersions(t *testing.T) {
	const path = "github.com/parquet-tools/parquet-go"
	info := &debug.BuildInfo{
		Main: debug.Module{Version: "v1.2.3"},
		Deps: []*debug.Module{{Path: path + "/source/s3", Version: "v0.1.0"}, {Path: path, Version: "v0.7.0"}},
	}
	for _, tc := range []struct {
		name         string
		info         *debug.BuildInfo
		app, library string
	}{
		{"installed", info, "v1.2.3", "v0.7.0"},
		{"development", &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}, "dev", "dev"},
		{"missing", nil, "dev", "dev"},
		{"replacement", &debug.BuildInfo{Deps: []*debug.Module{{Path: path, Version: "v0.6.0", Replace: &debug.Module{Version: "v0.7.1"}}}}, "dev", "v0.7.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, library := versions(tc.info)
			require.Equal(t, tc.app, app)
			require.Equal(t, tc.library, library)
		})
	}
}
