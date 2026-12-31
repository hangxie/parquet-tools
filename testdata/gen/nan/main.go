package main

import (
	"context"
	"log"
	"math"
	"os"

	"github.com/parquet-tools/parquet-go"
)

type Data struct {
	Value float64 `parquet:"name=value, type=DOUBLE"`
}

func main() {
	file, err := os.Create("nan.parquet")
	if err != nil {
		log.Fatalf("Failed to create file: %v", err)
	}

	pw, err := parquet.NewWriter[Data](context.Background(), file, parquet.WithNP(1))
	if err != nil {
		log.Fatalf("Failed to create parquet writer: %v", err)
	}

	data := Data{
		Value: math.NaN(),
	}

	if err := pw.Write(context.Background(), data); err != nil {
		log.Fatalf("Failed to write data: %v", err)
	}

	if err := pw.CloseContext(context.Background()); err != nil {
		log.Fatalf("Failed to close parquet writer: %v", err)
	}

	if err := file.Close(); err != nil {
		log.Fatalf("Failed to close file: %v", err)
	}
}
