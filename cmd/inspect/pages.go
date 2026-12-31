package inspect

import (
	"context"
	"errors"
	"fmt"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"

	pio "github.com/hangxie/parquet-tools/io"
	pschema "github.com/hangxie/parquet-tools/schema"
)

// readPages lists a column chunk's pages; an invalid chunk's error comes with the pages that could be read.
func (c Cmd) readPages(ctx context.Context, pr *pio.ParquetReader, rowGroupIndex, columnChunkIndex int, schemaNode *pschema.SchemaNode) ([]PageInfo, error) {
	pageHeaders, err := pr.GetAllPageHeaders(ctx, int32(rowGroupIndex), int32(columnChunkIndex))
	if err != nil {
		err = fmt.Errorf("failed to read page headers: %w", err)
		if !errors.Is(err, parquet.ErrInvalidFile) {
			return nil, err
		}
	}

	// Convert PageHeaderInfo to our output format
	pages := make([]PageInfo, len(pageHeaders))
	for i, headerInfo := range pageHeaders {
		pages[i] = c.convertPageHeaderInfo(headerInfo, schemaNode)
	}

	return pages, err
}

// convertPageHeaderInfo converts PageHeaderInfo from parquet-go to our JSON output format
func (c Cmd) convertPageHeaderInfo(headerInfo parquet.PageHeaderInfo, schemaNode *pschema.SchemaNode) PageInfo {
	pageInfo := PageInfo{
		Index:            headerInfo.Index,
		Offset:           headerInfo.Offset,
		Type:             headerInfo.PageType,
		CompressedSize:   headerInfo.CompressedSize,
		UncompressedSize: headerInfo.UncompressedSize,
	}

	if headerInfo.HasCRC {
		pageInfo.HasCrc = true
		pageInfo.Crc = fmt.Sprintf("%08x", uint32(headerInfo.CRC))
	}

	switch headerInfo.PageType {
	case format.PageType_DATA_PAGE:
		pageInfo.NumValues = &headerInfo.NumValues
		pageInfo.Encoding = &headerInfo.Encoding
		pageInfo.DefinitionLevelEncoding = &headerInfo.DefLevelEncoding
		pageInfo.RepetitionLevelEncoding = &headerInfo.RepLevelEncoding

		if headerInfo.HasStatistics {
			pageInfo.Statistics = c.buildStatistics(headerInfo.Statistics, schemaNode)
		}

	case format.PageType_DATA_PAGE_V2:
		pageInfo.NumValues = &headerInfo.NumValues
		pageInfo.NumNulls = &headerInfo.NumNulls
		pageInfo.NumRows = &headerInfo.NumRows
		pageInfo.Encoding = &headerInfo.Encoding
		pageInfo.DefinitionLevelsByteLength = &headerInfo.DefLevelBytes
		pageInfo.RepetitionLevelsByteLength = &headerInfo.RepLevelBytes
		pageInfo.IsCompressed = headerInfo.IsCompressed

		if headerInfo.HasStatistics {
			pageInfo.Statistics = c.buildStatistics(headerInfo.Statistics, schemaNode)
		}

	case format.PageType_DICTIONARY_PAGE:
		pageInfo.NumValues = &headerInfo.NumValues
		pageInfo.Encoding = &headerInfo.Encoding
		pageInfo.IsSorted = headerInfo.IsSorted

	case format.PageType_INDEX_PAGE:
		pageInfo.Note = "Index page (column index)"
	}

	return pageInfo
}

func (c Cmd) readPageValues(ctx context.Context, pr *pio.ParquetReader, rowGroupIndex, columnChunkIndex int, schemaNode *pschema.SchemaNode, pages []PageInfo, pageIndex int) ([]any, error) {
	if pageIndex < 0 || pageIndex >= len(pages) {
		return nil, fmt.Errorf("page index %d out of range [0, %d)", pageIndex, len(pages))
	}

	pageInfo := pages[pageIndex]

	// Handle different page types
	switch pageInfo.Type {
	case format.PageType_DICTIONARY_PAGE:
		return c.readDictionaryPageValues(ctx, pr, rowGroupIndex, columnChunkIndex, schemaNode)
	case format.PageType_DATA_PAGE, format.PageType_DATA_PAGE_V2:
		// Continue to process data pages below
	default:
		// For other page types (INDEX_PAGE, etc.), return empty
		return []any{}, nil
	}

	if pageInfo.NumValues == nil {
		return nil, fmt.Errorf("unable to get numValues for page")
	}

	var rowsBeforeRowGroup int64
	for i := range rowGroupIndex {
		rowsBeforeRowGroup += pr.Footer.RowGroups[i].NumRows
	}
	rowGroupRows := pr.Footer.RowGroups[rowGroupIndex].NumRows

	// Without a row range the row group is the smallest readable unit.
	firstRow, numRows, located := pageRowRange(ctx, pr, rowGroupIndex, columnChunkIndex, pages, pageIndex, rowGroupRows)
	if !located {
		firstRow, numRows = 0, rowGroupRows
	}

	columnReader, err := pr.OpenColumnReader(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open column reader: %w", err)
	}
	defer func() { _ = columnReader.Close() }()

	values, err := readColumnRows(ctx, columnReader, columnChunkIndex, rowsBeforeRowGroup+firstRow, numRows)
	if err != nil {
		return nil, err
	}
	if !located {
		values = pageValueSlice(values, pages, pageIndex)
	}

	return c.convertValuesToJSON(values, schemaNode), nil
}

// readColumnRows reads numRows rows of one column, skipRows rows into the file.
func readColumnRows(ctx context.Context, columnReader *parquet.ColumnReader, columnChunkIndex int, skipRows, numRows int64) ([]any, error) {
	leaves := columnReader.Schema().Leaves()
	if columnChunkIndex < 0 || columnChunkIndex >= len(leaves) {
		return nil, fmt.Errorf("column chunk %d has no leaf column", columnChunkIndex)
	}
	leaf := leaves[columnChunkIndex]
	if skipRows > 0 {
		if err := columnReader.SkipColumnRows(ctx, leaf, skipRows); err != nil {
			return nil, fmt.Errorf("failed to skip to page: %w", err)
		}
	}

	values, _, _, err := columnReader.ReadColumn(ctx, leaf, numRows)
	if err = pio.IgnoreUnknownValues(err); err != nil {
		return nil, fmt.Errorf("failed to read column values: %w", err)
	}
	return values, nil
}

// pageRowRange locates a data page in its row group as (firstRow, numRows).
// Page headers count values, not rows, and v2 num_rows is too often wrong.
func pageRowRange(ctx context.Context, pr *pio.ParquetReader, rowGroupIndex, columnChunkIndex int, pages []PageInfo, pageIndex int, rowGroupRows int64) (int64, int64, bool) {
	// One small read, saves reading the row group's earlier pages.
	index, err := pr.ReadOffsetIndex(ctx, int32(rowGroupIndex), int32(columnChunkIndex))
	if err == nil && index != nil {
		if firstRow, numRows, ok := offsetIndexRowRange(index.PageLocations, pages[pageIndex].Offset, rowGroupRows); ok {
			return firstRow, numRows, true
		}
	}
	if columnHasRepetition(pr, columnChunkIndex) {
		return 0, 0, false
	}
	return pageValueOffset(pages, pageIndex), int64(*pages[pageIndex].NumValues), true
}

// Page locations cover data pages only, so match on offset, not on index.
func offsetIndexRowRange(locations []*format.PageLocation, pageOffset, rowGroupRows int64) (int64, int64, bool) {
	for i, location := range locations {
		if location == nil || location.Offset != pageOffset {
			continue
		}
		endRow := rowGroupRows
		if i+1 < len(locations) && locations[i+1] != nil {
			endRow = locations[i+1].FirstRowIndex
		}
		if location.FirstRowIndex < 0 || endRow > rowGroupRows || endRow <= location.FirstRowIndex {
			return 0, 0, false
		}
		return location.FirstRowIndex, endRow - location.FirstRowIndex, true
	}
	return 0, 0, false
}

// An unresolvable path counts as repeated, keeping the caller conservative.
func columnHasRepetition(pr *pio.ParquetReader, columnChunkIndex int) bool {
	if pr.SchemaHandler == nil {
		return true
	}
	leaves := pr.SchemaHandler.Leaves()
	if columnChunkIndex < 0 || columnChunkIndex >= len(leaves) {
		return true
	}
	level, err := pr.SchemaHandler.MaxRepetitionLevel(leaves[columnChunkIndex])
	return err != nil || level > 0
}

// pageValueSlice cuts one page out of its row group's values.
func pageValueSlice(values []any, pages []PageInfo, pageIndex int) []any {
	start := pageValueOffset(pages, pageIndex)
	end := min(start+int64(*pages[pageIndex].NumValues), int64(len(values)))
	if start >= end {
		return []any{}
	}
	return values[start:end]
}

func pageValueOffset(pages []PageInfo, pageIndex int) int64 {
	var offset int64
	for i := range pageIndex {
		if pages[i].NumValues == nil {
			continue
		}
		if pages[i].Type != format.PageType_DATA_PAGE && pages[i].Type != format.PageType_DATA_PAGE_V2 {
			continue
		}
		offset += int64(*pages[i].NumValues)
	}
	return offset
}

func (c Cmd) readDictionaryPageValues(ctx context.Context, pr *pio.ParquetReader, rowGroupIndex, columnChunkIndex int, schemaNode *pschema.SchemaNode) ([]any, error) {
	values, err := pr.ReadDictionaryPageValues(ctx, int32(rowGroupIndex), int32(columnChunkIndex))
	if err != nil {
		return nil, fmt.Errorf("failed to read dictionary page values: %w", err)
	}

	return c.convertValuesToJSON(values, schemaNode), nil
}
