// Package buildinfo identifies the CLI and the Parquet library linked into it.
package buildinfo

import (
	"cmp"
	"runtime/debug"
)

var Version, ParquetVersion = func() (string, string) {
	info, _ := debug.ReadBuildInfo()
	return versions(info)
}()

func versions(info *debug.BuildInfo) (string, string) {
	var app, library string
	if info != nil {
		app = info.Main.Version
		for _, dep := range info.Deps {
			if dep.Path == "github.com/parquet-tools/parquet-go" {
				if dep.Replace != nil {
					dep = dep.Replace
				}
				library = dep.Version
				break
			}
		}
	}
	if app == "(devel)" {
		app = "dev"
	}
	return cmp.Or(app, "dev"), cmp.Or(library, "dev")
}
