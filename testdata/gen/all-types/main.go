package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type InnerMap struct {
	Map  map[string]int32 `parquet:"name=Map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, keyencoding=RLE_DICTIONARY, keycompression=SNAPPY, valuetype=INT32, valueencoding=RLE_DICTIONARY, valuecompression=GZIP"`
	List [][]byte         `parquet:"name=List, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=DECIMAL, valuescale=2, valueprecision=10, valueencoding=RLE_DICTIONARY, valuecompression=BROTLI"`
}

// there is no TIME_NANOS or TIMESTAMP_NANOS
// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#deprecated-time-convertedtype
// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#deprecated-timestamp-convertedtype
// Different encodings are used to demonstrate encoding compatibility:
// - BOOLEAN: RLE, BIT_PACKED
// - INT32/INT64: DELTA_BINARY_PACKED, RLE_DICTIONARY, BYTE_STREAM_SPLIT
// - FLOAT/DOUBLE: BYTE_STREAM_SPLIT, RLE_DICTIONARY
// - BYTE_ARRAY: DELTA_BYTE_ARRAY, DELTA_LENGTH_BYTE_ARRAY, RLE_DICTIONARY
// - FIXED_LEN_BYTE_ARRAY: BYTE_STREAM_SPLIT, RLE_DICTIONARY
type AllTypes struct {
	Bool              bool                `parquet:"name=Bool, type=BOOLEAN, encoding=RLE, compression=UNCOMPRESSED"`
	Int32             int32               `parquet:"name=Int32, type=INT32, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Int64             int64               `parquet:"name=Int64, type=INT64, encoding=RLE_DICTIONARY, compression=GZIP"`
	Int96             []byte              `parquet:"name=Int96, type=INT96, compression=LZ4_RAW"`
	Float             float32             `parquet:"name=Float, type=FLOAT, encoding=BYTE_STREAM_SPLIT, compression=ZSTD"`
	Float16Val        []byte              `parquet:"name=Float16Val, type=FIXED_LEN_BYTE_ARRAY, length=2, logicaltype=FLOAT16, encoding=PLAIN, compression=BROTLI"`
	Double            float64             `parquet:"name=Double, type=DOUBLE, encoding=BYTE_STREAM_SPLIT, compression=UNCOMPRESSED"`
	ByteArray         []byte              `parquet:"name=ByteArray, type=BYTE_ARRAY, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Enum              string              `parquet:"name=Enum, type=BYTE_ARRAY, convertedtype=ENUM, encoding=RLE_DICTIONARY, compression=GZIP"`
	Uuid              []byte              `parquet:"name=Uuid, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=UUID, encoding=PLAIN, compression=LZ4_RAW"`
	Json              []byte              `parquet:"name=Json, type=BYTE_ARRAY, convertedtype=JSON, encoding=RLE_DICTIONARY, compression=ZSTD"`
	Bson              []byte              `parquet:"name=Bson, type=BYTE_ARRAY, convertedtype=BSON, encoding=RLE_DICTIONARY, compression=BROTLI"`
	Json2             []byte              `parquet:"name=Json2, type=BYTE_ARRAY, logicaltype=JSON, encoding=RLE_DICTIONARY, compression=UNCOMPRESSED"`
	Bson2             []byte              `parquet:"name=Bson2, type=BYTE_ARRAY, logicaltype=BSON, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Variant           any                 `parquet:"name=Variant, type=VARIANT, logicaltype=VARIANT, encoding=RLE_DICTIONARY, compression=GZIP"`
	FixedLenByteArray []byte              `parquet:"name=FixedLenByteArray, type=FIXED_LEN_BYTE_ARRAY, length=10, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	Utf8              string              `parquet:"name=Utf8, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY, compression=ZSTD"`
	Utf82             string              `parquet:"name=Utf8_2, type=BYTE_ARRAY, logicaltype=STRING, encoding=PLAIN, compression=BROTLI"`
	ConvertedInt8     int32               `parquet:"name=Int_8, type=INT32, convertedtype=INT32, convertedtype=INT_8, encoding=RLE_DICTIONARY, compression=UNCOMPRESSED"`
	ConvertedInt16    int32               `parquet:"name=Int_16, type=INT32, convertedtype=INT_16, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	ConvertedInt32    int32               `parquet:"name=Int_32, type=INT32, convertedtype=INT_32, encoding=RLE_DICTIONARY, compression=GZIP"`
	ConvertedInt64    int64               `parquet:"name=Int_64, type=INT64, convertedtype=INT_64, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	ConvertedUint8    int32               `parquet:"name=Uint_8, type=INT32, convertedtype=UINT_8, encoding=RLE_DICTIONARY, compression=ZSTD"`
	ConvertedUint16   int32               `parquet:"name=Uint_16, type=INT32, convertedtype=UINT_16, encoding=RLE_DICTIONARY, compression=BROTLI"`
	ConvertedUint32   int32               `parquet:"name=Uint_32, type=INT32, convertedtype=UINT_32, compression=UNCOMPRESSED"`
	ConvertedUint64   int64               `parquet:"name=Uint_64, type=INT64, convertedtype=UINT_64, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Date              int32               `parquet:"name=Date, type=INT32, convertedtype=DATE, encoding=RLE_DICTIONARY, compression=GZIP"`
	Date2             int32               `parquet:"name=Date2, type=INT32, logicaltype=DATE, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	TimeMillis        int32               `parquet:"name=TimeMillis, type=INT32, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=MILLIS, encoding=RLE_DICTIONARY, compression=ZSTD"`
	TimeMillis2       int32               `parquet:"name=TimeMillis2, type=INT32, logicaltype=TIME, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS, encoding=RLE_DICTIONARY, compression=BROTLI"`
	TimeMicros        int64               `parquet:"name=TimeMicros, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=MICROS, encoding=RLE_DICTIONARY, compression=UNCOMPRESSED"`
	TimeMicros2       int64               `parquet:"name=TimeMicros2, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=MICROS, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	TimeNanos2        int64               `parquet:"name=TimeNanos2, type=INT64, logicaltype=TIME, logicaltype.isadjustedtoutc=false, logicaltype.unit=NANOS, encoding=RLE_DICTIONARY, compression=GZIP"`
	TimestampMillis   int64               `parquet:"name=TimestampMillis, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=MILLIS, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	TimestampMillis2  int64               `parquet:"name=TimestampMillis2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS, encoding=RLE_DICTIONARY, compression=ZSTD"`
	TimestampMicros   int64               `parquet:"name=TimestampMicros, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=MICROS, encoding=RLE_DICTIONARY, compression=BROTLI"`
	TimestampMicros2  int64               `parquet:"name=TimestampMicros2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=MICROS, encoding=RLE_DICTIONARY, compression=UNCOMPRESSED"`
	TimestampNanos2   int64               `parquet:"name=TimestampNanos2, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=NANOS, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	Interval          []byte              `parquet:"name=Interval, type=FIXED_LEN_BYTE_ARRAY, convertedtype=INTERVAL, length=12, encoding=PLAIN, compression=GZIP"`
	Decimal1          int32               `parquet:"name=Decimal1, type=INT32, convertedtype=DECIMAL, scale=2, precision=9, encoding=RLE_DICTIONARY, compression=LZ4_RAW"`
	Decimal2          int64               `parquet:"name=Decimal2, type=INT64, convertedtype=DECIMAL, scale=2, precision=18, encoding=RLE_DICTIONARY, compression=ZSTD"`
	Decimal3          []byte              `parquet:"name=Decimal3, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12, encoding=PLAIN, compression=BROTLI"`
	Decimal4          []byte              `parquet:"name=Decimal4, type=BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=20, encoding=RLE_DICTIONARY, compression=UNCOMPRESSED"`
	Decimal5          int32               `parquet:"name=decimal5, type=INT32, scale=2, precision=9, logicaltype=DECIMAL, logicaltype.precision=9, logicaltype.scale=2, encoding=RLE_DICTIONARY, compression=SNAPPY"`
	DecimalPointer    *[]byte             `parquet:"name=DecimalPointer, type=FIXED_LEN_BYTE_ARRAY, convertedtype=DECIMAL, scale=2, precision=10, length=12, repetitiontype=OPTIONAL, encoding=RLE_DICTIONARY, compression=GZIP"`
	Map               map[string]int32    `parquet:"name=Map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32, keyencoding=RLE_DICTIONARY, valueencoding=RLE_DICTIONARY, keycompression=LZ4_RAW, valuecompression=ZSTD"`
	List              []string            `parquet:"name=List, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8, valuecompression=ZSTD"`
	Repeated          []int32             `parquet:"name=Repeated, type=INT32, repetitiontype=REPEATED, encoding=RLE_DICTIONARY, compression=BROTLI"`
	NestedMap         map[string]InnerMap `parquet:"name=NestedMap, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, keycompression=UNCOMPRESSED, valuetype=STRUCT"`
	NestedList        []InnerMap          `parquet:"name=NestedList, type=LIST, valuetype=STRUCT"`
}

func main() {
	fw, err := os.Create("all-types.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}

	pw, err := parquet.NewWriter[AllTypes](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithRowGroupSize(128*1024*1024),
		parquet.WithPageSize(8*1024),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}
	decimals := []int32{0, 1, 22, 333, 4444, 0, -1, -22, -333, -4444}
	interval := make([]byte, 4)
	for i := range 5 {
		ts := time.Date(2022, time.January, 1, i, i, i, i*1_001_000, time.UTC)
		strI := fmt.Sprintf("%d", i)
		binary.LittleEndian.PutUint32(interval, uint32(i))
		jsonObj := map[string]int{
			strI: i,
		}
		jsonStr, err := json.Marshal(jsonObj)
		if err != nil {
			log.Fatal(err)
		}
		bsonStr, err := bson.Marshal(jsonObj)
		if err != nil {
			log.Fatal(err)
		}
		value := AllTypes{
			Bool:              i%2 == 0,
			Int32:             int32(i),
			Int64:             int64(i),
			Int96:             parquet.TimeToINT96(ts),
			Float:             float32(i) * 0.5,
			Float16Val:        parquet.Float32ToFloat16(float32(i) * 0.5),
			Double:            float64(i) * 0.5,
			ByteArray:         []byte(fmt.Sprintf("ByteArray-%d", i)),
			Enum:              fmt.Sprintf("Enum-%d", i),
			Uuid:              bytes.Repeat([]byte{byte(i)}, 16),
			Json:              jsonStr,
			Bson:              bsonStr,
			Json2:             jsonStr,
			Bson2:             bsonStr,
			Variant:           map[string]any{strI: i},
			FixedLenByteArray: []byte(fmt.Sprintf("Fixed-%04d", i)),
			Utf8:              fmt.Sprintf("UTF8-%d", i),
			Utf82:             fmt.Sprintf("UTF8_2-%d", i),
			ConvertedInt8:     int32(i),
			ConvertedInt16:    int32(i),
			ConvertedInt32:    int32(i),
			ConvertedInt64:    int64(i),
			ConvertedUint8:    int32(i),
			ConvertedUint16:   int32(i),
			ConvertedUint32:   int32(i),
			ConvertedUint64:   int64(i),
			Date:              int32(i * -1000),
			Date2:             int32(i * 1000),
			TimeMillis:        int32(i) * 1_001,
			TimeMillis2:       int32(i) * 1_001,
			TimeMicros:        int64(i) * 1_000_001,
			TimeMicros2:       int64(i) * 1_000_001,
			TimeNanos2:        int64(i) * 1_000_000_001,
			TimestampMillis:   int64(i) + 1_640_995_200_000,
			TimestampMillis2:  int64(i) + 1_640_995_200_000,
			TimestampMicros:   int64(i) + 1_640_995_200_000_000,
			TimestampMicros2:  int64(i) + 1_640_995_200_000_000,
			TimestampNanos2:   int64(i) + 1_640_995_200_000_000_000,
			Interval:          bytes.Repeat(interval, 3),
			Decimal1:          decimals[i],
			Decimal2:          int64(decimals[i]),
			Decimal3:          decimalBytes(decimals[i], 12),
			Decimal4:          decimalBytes(decimals[i], 0),
			Decimal5:          decimals[i],
			DecimalPointer:    nil,
			Map:               map[string]int32{},
			List:              []string{},
			Repeated:          []int32{},
			NestedMap:         map[string]InnerMap{},
			NestedList:        []InnerMap{},
		}
		if i%2 == 0 {
			value.DecimalPointer = nil
		} else {
			value.DecimalPointer = &value.Decimal3
		}
		for j := range i {
			key := fmt.Sprintf("Composite-%d", j)
			value.Map[key] = int32(j)
			value.List = append(value.List, key)
			value.Repeated = append(value.Repeated, int32(j))
			nested := InnerMap{
				Map:  map[string]int32{},
				List: [][]byte{},
			}
			for k := range j {
				key := fmt.Sprintf("Embedded-%d", k)
				nested.Map[key] = int32(k)
				nested.List = append(nested.List, decimalBytes(decimals[k], 12))
			}
			value.NestedMap[key] = nested
			value.NestedList = append(value.NestedList, nested)
		}

		if err = pw.Write(context.Background(), value); err != nil {
			log.Fatalln("Write error", err)
		}
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		log.Fatalln("close parquet writer", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}

// Preserve the integer part used by the original fixtures before applying the column scale.
func decimalBytes(value, width int32) []byte {
	b, err := parquet.StrIntToBinary(fmt.Sprint(value/100), "BigEndian", width, true)
	if err != nil {
		log.Fatal(err)
	}
	return b
}
