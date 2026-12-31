package schema

import (
	"testing"

	"github.com/parquet-tools/parquet-go/format"
)

func TestPtrEqual(t *testing.T) {
	one, anotherOne, two := 1, 1, 2
	tests := []struct {
		name string
		a    *int
		b    *int
		want bool
	}{
		{name: "both nil", want: true},
		{name: "left nil", b: &one},
		{name: "right nil", a: &one},
		{name: "equal", a: &one, b: &anotherOne, want: true},
		{name: "different", a: &one, b: &two},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ptrEqual(tt.a, tt.b); got != tt.want {
				t.Fatalf("ptrEqual() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestCollectionAnnotations(t *testing.T) {
	list := &format.LogicalType{LIST: &format.ListType{}}
	mapping := &format.LogicalType{MAP: &format.MapType{}}
	for _, tc := range []struct {
		name      string
		converted format.ConvertedType
		logical   *format.LogicalType
		want      bool
	}{
		{"list", format.ConvertedType_LIST, list, true},
		{"map", format.ConvertedType_MAP, mapping, true},
		{"conflict", format.ConvertedType_MAP, list, false},
		{"unrelated", format.ConvertedType_UTF8, mapping, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy := &SchemaNode{SchemaElement: format.SchemaElement{ConvertedType: &tc.converted}}
			annotated := &SchemaNode{SchemaElement: format.SchemaElement{ConvertedType: &tc.converted, LogicalType: tc.logical}}
			if logicalSchemaEqual(legacy, annotated) != tc.want || logicalSchemaEqual(annotated, legacy) != tc.want {
				t.Fatalf("expected compatibility in both directions to be %t", tc.want)
			}
		})
	}
}
