package io

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

// codecsWithLevels lists codecs that support compression levels.
var codecsWithLevels = map[string]format.CompressionCodec{
	"GZIP":    format.CompressionCodec_GZIP,
	"ZSTD":    format.CompressionCodec_ZSTD,
	"BROTLI":  format.CompressionCodec_BROTLI,
	"LZ4_RAW": format.CompressionCodec_LZ4_RAW,
	"LZ4":     format.CompressionCodec_LZ4,
}

// codecsWithoutLevels lists codecs that do not support levels.
var codecsWithoutLevels = map[string]bool{
	"SNAPPY":       true,
	"UNCOMPRESSED": true,
}

// parseCompressionLevel parses a single "CODEC=LEVEL" item and returns the
// normalized codec name and level. Returns an error for invalid format,
// unknown/unsupported codecs, or non-integer levels.
func parseCompressionLevel(item string) (string, int32, error) {
	codec, levelStr, ok := strings.Cut(item, "=")
	if !ok {
		return "", 0, fmt.Errorf("invalid compression level format [%s], expected 'CODEC=LEVEL'", item)
	}

	codec = strings.TrimSpace(codec)
	levelStr = strings.TrimSpace(levelStr)

	if codec == "" {
		return "", 0, fmt.Errorf("empty codec in [%s]", item)
	}
	if levelStr == "" {
		return "", 0, fmt.Errorf("empty level in [%s]", item)
	}

	codec = strings.ToUpper(codec)

	if codecsWithoutLevels[codec] {
		return "", 0, fmt.Errorf("codec [%s] does not support compression levels; supported codecs with levels: GZIP, ZSTD, BROTLI, LZ4, LZ4_RAW", codec)
	}
	if _, ok := codecsWithLevels[codec]; !ok {
		return "", 0, fmt.Errorf("unknown codec [%s]; supported: GZIP, ZSTD, BROTLI, LZ4, LZ4_RAW (SNAPPY/UNCOMPRESSED do not accept levels)", codec)
	}

	level, err := strconv.ParseInt(levelStr, 10, 32)
	if err != nil {
		return "", 0, fmt.Errorf("invalid compression level [%s] for codec [%s]: must be an integer in the signed 32-bit range", levelStr, codec)
	}

	return codec, int32(level), nil
}

// ParseCompressionLevels parses compression level specifications and returns
// writer options for each. Input is a slice of strings, each containing one or
// more comma-separated CODEC=LEVEL pairs. Inputs are processed left-to-right;
// later values override earlier ones for the same codec.
func ParseCompressionLevels(levels []string) ([]parquet.WriterOption, error) {
	if len(levels) == 0 {
		return nil, nil
	}

	parsed := make(map[string]int32)
	var order []string
	for _, entry := range levels {
		for item := range strings.SplitSeq(entry, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}

			codec, level, err := parseCompressionLevel(item)
			if err != nil {
				return nil, err
			}
			if err := validateCompressionLevel(codec, level); err != nil {
				return nil, err
			}

			if _, exists := parsed[codec]; !exists {
				order = append(order, codec)
			}
			parsed[codec] = level
		}
	}

	if len(order) == 0 {
		return nil, nil
	}

	opts := make([]parquet.WriterOption, 0, len(order))
	for _, codec := range order {
		opts = append(opts, parquet.WithCompressionLevel(codecsWithLevels[codec], parsed[codec]))
	}
	return opts, nil
}

func validateCompressionLevel(codec string, level int32) error {
	codec = strings.ToUpper(codec)
	var minLevel, maxLevel int32
	switch codec {
	case "GZIP":
		minLevel, maxLevel = 1, 9
	case "ZSTD":
		minLevel, maxLevel = 1, 22
	case "BROTLI":
		minLevel, maxLevel = 0, 11
	case "LZ4":
		// The deprecated codec maps levels onto lz4's high compression levels, which start at 1.
		minLevel, maxLevel = 1, 9
	case "LZ4_RAW":
		minLevel, maxLevel = 0, 9
	default:
		return fmt.Errorf("unknown codec [%s]", codec)
	}
	if level < minLevel || level > maxLevel {
		return fmt.Errorf("compression level [%d] out of range for [%s]: expected %d-%d", level, codec, minLevel, maxLevel)
	}
	return nil
}
