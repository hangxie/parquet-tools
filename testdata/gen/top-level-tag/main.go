package main

import (
	"context"
	"fmt"
	"os"
	"strconv"

	"github.com/hangxie/parquet-go/v3/parquet"
	"github.com/hangxie/parquet-go/v3/source/local"
	"github.com/hangxie/parquet-go/v3/writer"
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
	fw, err := local.NewLocalFileWriter(name)
	if err != nil {
		return fmt.Errorf("cannot create local file: %w", err)
	}

	// write
	pw, err := writer.NewParquetWriterWithContext(context.Background(), fw, jsonSchema,
		writer.WithNP(4),
		writer.WithRowGroupSize(128*1024*1024),
		writer.WithCompressionCodec(parquet.CompressionCodec_LZ4_RAW),
	)
	if err != nil {
		return fmt.Errorf("cannot create parquet writer: %w", err)
	}

	for i := range 3 {
		stu := Student{
			Name: "StudentName" + strconv.Itoa(i),
			Id:   int64(i * i),
		}

		if err = pw.WriteWithContext(context.Background(), stu); err != nil {
			return fmt.Errorf("error from Write(): %w", err)
		}
	}
	if err = pw.WriteStopWithContext(context.Background()); err != nil {
		return fmt.Errorf("error from WriteStop(): %w", err)
	}
	if err = fw.Close(); err != nil {
		return fmt.Errorf("error from Close(): %w", err)
	}

	return nil
}
