package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type RecordType struct {
	Lol [][]string
}

var jsonSchema = `
{
  "Tag": "name=parquet_go_root, repetitiontype=REQUIRED",
  "Fields": [
    {
      "Tag": "name=lol, inname=Lol, type=LIST, repetitiontype=REQUIRED",
      "Fields": [
	    {
		  "Tag": "name=element, type=LIST, repetitiontype=REQUIRED",
		  "Fields": [
		    {
			  "Tag": "name=element, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"
			}
		  ]
		}
	  ]
    }
  ]
}
`

func main() {
	var err error
	fw, err := os.Create("list-of-list.parquet")
	if err != nil {
		fmt.Println("Can't create local file", err)
		os.Exit(1)
	}

	// write
	pw, err := parquet.NewWriter[any](context.Background(), fw, parquet.WithSchema(jsonSchema), parquet.WithNP(1),
		parquet.WithRowGroupSize(128*1024*1024),
		parquet.WithCompressionCodec(format.CompressionCodec_LZ4),
	)
	if err != nil {
		fmt.Println("Can't create parquet writer", err)
		os.Exit(1)
	}

	for i := range 5 {
		rec := RecordType{
			Lol: make([][]string, i),
		}
		for j := range i {
			rec.Lol[j] = make([]string, j)
			for k := range j {
				rec.Lol[j][k] = fmt.Sprintf("%d-%d-%d", i+1, j+1, k+1)
			}
		}
		if err = pw.Write(context.Background(), rec); err != nil {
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
}
