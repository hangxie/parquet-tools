package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// this is for cat test (csv/tsv)
type Shoe struct {
	ShoeBrand string `parquet:"name=_shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

// this is for meta/schema test
type InnerMap struct {
	Map  map[string]int32 `parquet:"name=_Map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	List [][]byte         `parquet:"name=_List, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=DECIMAL, valuescale=2, valueprecision=10"`
}

type PargoPrefix struct {
	NestedMap  map[string]InnerMap `parquet:"name=_NestedMap, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=STRUCT"`
	NestedList []InnerMap          `parquet:"name=_NestedList, type=LIST, valuetype=STRUCT"`
}

func main() {
	// "nested" parquet file for schema/meta test
	fw, err := os.Create("pargo-prefix-nested.parquet")
	if err != nil {
		fmt.Println("Can't create local file", err)
		os.Exit(1)
	}

	pw, err := parquet.NewWriter[PargoPrefix](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithRowGroupSize(128*1024*1024),
		parquet.WithPageSize(8*1024),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		fmt.Println("Can't create parquet writer", err)
		os.Exit(1)
	}

	decimals := []int32{0, 1, 22, 333, 4444, 0, -1, -22, -333, -4444}
	for i := range 10 {
		value := PargoPrefix{
			NestedMap:  map[string]InnerMap{},
			NestedList: []InnerMap{},
		}
		for j := range i {
			key := fmt.Sprintf("Composite-%d", j)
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
		fmt.Println("close parquet writer", err)
		os.Exit(1)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}

	// "flat" parquet file for cat command's CSV/TSV tests
	fw, err = os.Create("pargo-prefix-flat.parquet")
	if err != nil {
		fmt.Println("Can't create local file", err)
		os.Exit(1)
	}

	shoeWriter, err := parquet.NewWriter[Shoe](context.Background(), fw,
		parquet.WithNP(4),
		parquet.WithCompressionCodec(format.CompressionCodec_GZIP),
	)
	if err != nil {
		fmt.Println("Can't create parquet writer", err)
		os.Exit(1)
	}

	if err := shoeWriter.Write(context.Background(), Shoe{"nike", "air_griffey"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err := shoeWriter.Write(context.Background(), Shoe{"fila", "grant_hill_2"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err := shoeWriter.Write(context.Background(), Shoe{"steph_curry", "curry7"}); err != nil {
		log.Fatalln("Write error", err)
	}
	if err = shoeWriter.CloseContext(context.Background()); err != nil {
		fmt.Println("close parquet writer", err)
		os.Exit(1)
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
