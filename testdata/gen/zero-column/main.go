package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
)

// Mimics pa.table({}) with rows: the schema root has no children but num_rows is set.
func main() {
	fw, err := os.Create("zero-column.parquet")
	if err != nil {
		fmt.Println("Can't create local file", err)
		os.Exit(1)
	}
	pw, err := parquet.NewWriter[struct{}](context.Background(), fw)
	if err != nil {
		fmt.Println("Can't create parquet writer", err)
		os.Exit(1)
	}
	for range 3 {
		if err = pw.Write(context.Background(), struct{}{}); err != nil {
			fmt.Println("Write error", err)
			os.Exit(1)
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
