package io

import (
	"fmt"
	"math"
	"runtime"

	"github.com/parquet-tools/parquet-go"

	"github.com/hangxie/parquet-tools/internal/buildinfo"
)

// ParseValueMode resolves the CLI representation, including the default for direct callers.
func ParseValueMode(value string) (parquet.ValueMode, error) {
	switch value {
	case "", "interpreted":
		return parquet.ValueModeInterpreted, nil
	case "raw":
		return parquet.ValueModeRaw, nil
	default:
		return 0, fmt.Errorf("invalid value mode %q, expected interpreted or raw", value)
	}
}

func writerOpts(option WriteOption, columnKeys []writerColumnKey) ([]parquet.WriterOption, error) {
	createdBy := "parquet-tools " + buildinfo.Version + " parquet " + buildinfo.ParquetVersion
	opts := []parquet.WriterOption{parquet.WithCreatedBy(createdBy)}
	if option.BinaryMinMaxTruncateLength < 0 {
		return nil, fmt.Errorf("binary min/max truncate length must not be negative: %d", option.BinaryMinMaxTruncateLength)
	}
	if option.BinaryMinMaxTruncateLength > math.MaxInt32 {
		return nil, fmt.Errorf("binary min/max truncate length must not exceed %d: %d", math.MaxInt32, option.BinaryMinMaxTruncateLength)
	}
	if option.BinaryMinMaxTruncateLength > 0 {
		opts = append(opts, parquet.WithBinaryMinMaxTruncateLength(int32(option.BinaryMinMaxTruncateLength)))
	}
	if option.MaxDictionarySize < 0 {
		return nil, fmt.Errorf("maximum dictionary size must not be negative: %d", option.MaxDictionarySize)
	}
	if option.MaxDictionarySize > 0 {
		opts = append(opts, parquet.WithMaxDictionarySize(option.MaxDictionarySize))
	}
	if option.CompressionCodec != "" {
		codec, err := compressionCodec(option.CompressionCodec)
		if err != nil {
			return nil, err
		}
		opts = append(opts, parquet.WithCompressionCodec(codec))
	}
	compressionLevelOpts, err := ParseCompressionLevels(option.CompressionLevel)
	if err != nil {
		return nil, err
	}
	opts = append(opts, compressionLevelOpts...)
	dpv := option.DataPageVersion
	if dpv == 0 {
		dpv = 2 // match CLI default and preserve existing writer behavior
	}
	opts = append(opts, parquet.WithDataPageVersion(dpv))
	if option.PageSize > 0 {
		opts = append(opts, parquet.WithPageSize(option.PageSize))
	}
	if option.RowGroupSize > 0 {
		opts = append(opts, parquet.WithRowGroupSize(option.RowGroupSize))
	}
	if option.WriteCRC {
		opts = append(opts, parquet.WithWriteCRC(true))
	}
	if option.EnforceUTF8 {
		opts = append(opts, parquet.WithEnforceUTF8(true))
	}
	encryptionOpts, err := writerEncryptionOpts(option, columnKeys)
	if err != nil {
		return nil, err
	}
	opts = append(opts, encryptionOpts...)
	if option.ValueMode != parquet.ValueModeInterpreted {
		opts = append(opts, parquet.WithValueMode(option.ValueMode))
	}
	opts = append(opts, parquet.WithNP(int64(runtime.NumCPU())))
	return opts, nil
}
