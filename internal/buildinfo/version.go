// Package buildinfo identifies the CLI and the Parquet library linked into it.
package buildinfo

import (
	"cmp"
	"runtime/debug"
)

// linkedVersion is set by the release and Makefile builds.
var linkedVersion string

var Version, ParquetVersion = func() (string, string) {
	info, _ := debug.ReadBuildInfo()
	return versions(linkedVersion, info)
}()

func versions(linked string, info *debug.BuildInfo) (string, string) {
	app, library := linked, ""
	if info != nil {
		app = cmp.Or(app, info.Main.Version)
		for _, dep := range info.Deps {
			if dep.Path == "github.com/parquet-tools/parquet" {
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
