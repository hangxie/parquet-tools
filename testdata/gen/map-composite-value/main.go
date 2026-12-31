package main

import (
	"context"
	"log"
	"os"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// Ported from parquet-go's example/json_schema. A struct tag cannot declare a
// MAP whose value is a LIST, so the schema is JSON.

type Person struct {
	Name string
	Id   int64
}

type Student struct {
	Name     string
	Age      int32
	Id       int64
	Weight   float32
	Sex      bool
	Classes  []string
	Scores   map[string][]float32
	Friends  []Person
	Teachers []Person
}

var jsonSchema = `
{
  "Tag": "name=parquet_go_root, repetitiontype=REQUIRED",
  "Fields": [
    {"Tag": "name=name, inname=Name, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"},
    {"Tag": "name=age, inname=Age, type=INT32, repetitiontype=REQUIRED"},
    {"Tag": "name=id, inname=Id, type=INT64, repetitiontype=REQUIRED"},
    {"Tag": "name=weight, inname=Weight, type=FLOAT, repetitiontype=REQUIRED"},
    {"Tag": "name=sex, inname=Sex, type=BOOLEAN, repetitiontype=REQUIRED"},
    {"Tag": "name=classes, inname=Classes, type=LIST, repetitiontype=REQUIRED",
     "Fields": [{"Tag": "name=element, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"}]
    },
    {"Tag": "name=scores, inname=Scores, type=MAP, repetitiontype=REQUIRED",
     "Fields": [
       {"Tag": "name=key, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"},
       {"Tag": "name=value, type=LIST, repetitiontype=REQUIRED",
        "Fields": [{"Tag": "name=element, type=FLOAT, repetitiontype=REQUIRED"}]
       }
     ]
    },
    {"Tag": "name=friends, inname=Friends, type=LIST, repetitiontype=REQUIRED",
     "Fields": [
       {"Tag": "name=element, repetitiontype=REQUIRED",
        "Fields": [
          {"Tag": "name=name, inname=Name, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"},
          {"Tag": "name=id, inname=Id, type=INT64, repetitiontype=REQUIRED"}
        ]
       }
     ]
    },
    {"Tag": "name=teachers, inname=Teachers, repetitiontype=REPEATED",
     "Fields": [
       {"Tag": "name=name, inname=Name, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=REQUIRED"},
       {"Tag": "name=id, inname=Id, type=INT64, repetitiontype=REQUIRED"}
     ]
    }
  ]
}
`

func main() {
	fw, err := os.Create("map-composite-value.parquet")
	if err != nil {
		log.Fatalln("Can't create local file", err)
	}
	pw, err := parquet.NewWriter[any](context.Background(), fw, parquet.WithSchema(jsonSchema), parquet.WithNP(1),
		parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	)
	if err != nil {
		log.Fatalln("Can't create parquet writer", err)
	}

	scores := []map[string][]float32{{"Math": {89.5, 99.4}}, {"Physics": {100.0, 95.3}}}
	for i := range 10 {
		stu := Student{
			Name:    "StudentName",
			Age:     int32(20 + i%5),
			Id:      int64(i),
			Weight:  50.0 + float32(i)*0.1,
			Sex:     i%2 == 0,
			Classes: []string{"Math", "Physics"},
			// One entry per map, since entries are written in Go's random map order.
			Scores:   scores[i%2],
			Friends:  []Person{{Name: "Jack", Id: 1}},
			Teachers: []Person{{Name: "Tom", Id: 2}},
		}
		if err := pw.Write(context.Background(), stu); err != nil {
			log.Fatalln("Write error", err)
		}
	}
	if err := pw.CloseContext(context.Background()); err != nil {
		log.Fatalln("close parquet writer", err)
	}
	if err := fw.Close(); err != nil {
		log.Fatalln("Close error", err)
	}
}
