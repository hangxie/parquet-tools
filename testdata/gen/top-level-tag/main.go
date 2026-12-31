package main

import (
	"context"
	"fmt"
	"os"
	"strconv"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type Student struct {
	Name string
	Id   int64
}

const jsonSchema1 string = `
{
  "Tag": "name=top_level_tag1",
  "Fields": [
    {
      "Tag": "name=Name, type=BYTE_ARRAY, convertedtype=UTF8"
    },
    {
      "Tag": "name=Id, type=INT64"
    }
  ]
}
`

const jsonSchema2 string = `
{
  "Tag": "name=top_level_tag2",
  "Fields": [
    {
      "Tag": "name=Name, type=BYTE_ARRAY, convertedtype=UTF8"
    },
    {
      "Tag": "name=Id, type=INT64"
    }
  ]
}
`

func main() {
	if err := genParquet("top-level-tag1.parquet", jsonSchema1); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	if err := genParquet("top-level-tag2.parquet", jsonSchema2); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

func genParquet(name, jsonSchema string) error {
	var err error
	fw, err := os.Create(name)
	if err != nil {
		return fmt.Errorf("cannot create local file: %w", err)
	}

	// write
	pw, err := parquet.NewWriter[any](context.Background(), fw, parquet.WithSchema(jsonSchema), parquet.WithNP(4),
		parquet.WithRowGroupSize(128*1024*1024),
		parquet.WithCompressionCodec(format.CompressionCodec_LZ4_RAW),
	)
	if err != nil {
		return fmt.Errorf("cannot create parquet writer: %w", err)
	}

	for i := range 3 {
		stu := Student{
			Name: "StudentName" + strconv.Itoa(i),
			Id:   int64(i * i),
		}

		if err = pw.Write(context.Background(), stu); err != nil {
			return fmt.Errorf("error from Write(): %w", err)
		}
	}
	if err = pw.CloseContext(context.Background()); err != nil {
		return fmt.Errorf("close parquet writer: %w", err)
	}
	if err = fw.Close(); err != nil {
		return fmt.Errorf("error from Close(): %w", err)
	}

	return nil
}
