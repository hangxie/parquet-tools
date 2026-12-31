package io

import (
	"fmt"
	"slices"
	"strings"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// PathDelimiter joins column path components into one map key.
const PathDelimiter = "\x01"

// keyColumnPath turns a PathDelimiter-joined key back into a column path.
func keyColumnPath(key string) parquet.ColumnPath {
	return strings.Split(key, PathDelimiter)
}

// InNamePaths returns the Go field names from the root down to each schema element, by element index.
func InNamePaths(sh *parquet.SchemaHandler) ([][]string, error) {
	if sh == nil || len(sh.SchemaElements) == 0 {
		return nil, nil
	}
	names := make([]string, len(sh.SchemaElements))
	for i := range names {
		name, err := sh.GetInName(int32(i))
		if err != nil {
			return nil, err
		}
		names[i] = name
	}
	paths := make([][]string, len(names))
	paths[0] = []string{names[0]}
	stack := []int32{0}
	for len(stack) > 0 {
		parent := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, child := range sh.Children(parent) {
			paths[child] = append(slices.Clip(paths[parent]), names[child])
			stack = append(stack, child)
		}
	}
	return paths, nil
}

// internalFooter copies footer with its schema and chunk paths in the Go field names of sh,
// leaving footer unchanged.
func internalFooter(footer *format.FileMetaData, sh *parquet.SchemaHandler) (*format.FileMetaData, error) {
	if footer == nil || len(footer.Schema) == 0 || sh == nil {
		return footer, nil
	}
	if len(sh.SchemaElements) != len(footer.Schema) {
		return nil, fmt.Errorf("footer has %d schema elements for %d in the schema", len(footer.Schema), len(sh.SchemaElements))
	}
	paths, err := InNamePaths(sh)
	if err != nil {
		return nil, err
	}
	leaves := sh.Leaves()
	out := *footer
	out.Schema = make([]*format.SchemaElement, len(footer.Schema))
	for i, element := range footer.Schema {
		if element == nil || paths[i] == nil {
			out.Schema[i] = element
			continue
		}
		renamed := *element
		renamed.Name = paths[i][len(paths[i])-1]
		out.Schema[i] = &renamed
	}
	out.RowGroups = make([]*format.RowGroup, len(footer.RowGroups))
	for i, rowGroup := range footer.RowGroups {
		if rowGroup == nil {
			continue
		}
		// Chunks follow schema leaf order, so they match by position.
		if len(rowGroup.Columns) != len(leaves) {
			return nil, fmt.Errorf("row group %d has %d column chunks for %d leaf columns", i, len(rowGroup.Columns), len(leaves))
		}
		rg := *rowGroup
		rg.Columns = make([]*format.ColumnChunk, len(rowGroup.Columns))
		for j, chunk := range rowGroup.Columns {
			if chunk == nil || chunk.MetaData == nil {
				rg.Columns[j] = chunk
				continue
			}
			c, md := *chunk, *chunk.MetaData
			md.PathInSchema = slices.Clone(paths[leaves[j]][1:])
			c.MetaData = &md
			rg.Columns[j] = &c
		}
		out.RowGroups[i] = &rg
	}
	return &out, nil
}
