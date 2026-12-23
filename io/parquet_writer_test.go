package io

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWritersKeepTheirFile(t *testing.T) {
	pf := &mockFileWriter{}
	writers := map[string]fileWriter{
		"generic": &GenericWriter{output: output{pf}},
		"csv":     &CSVWriter{output: output{pf}},
		"json":    &JSONWriter{output: output{pf}},
	}
	for name, w := range writers {
		t.Run(name, func(t *testing.T) {
			require.Same(t, pf, w.file())
		})
	}
}
