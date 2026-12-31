package io

import (
	"reflect"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// noElement marks a Go value with no schema element behind it.
const noElement int32 = -1

// legacySchema finds a group's children by Go field name, indexing each group on first use.
type legacySchema struct {
	*parquet.SchemaHandler
	names map[int32]map[string]int32
}

func newLegacySchema(sh *parquet.SchemaHandler) *legacySchema {
	return &legacySchema{SchemaHandler: sh, names: map[int32]map[string]int32{}}
}

func (s *legacySchema) childNames(idx int32) map[string]int32 {
	names, ok := s.names[idx]
	if !ok {
		children := s.Children(idx)
		names = make(map[string]int32, len(children))
		for _, child := range children {
			if name, err := s.GetInName(child); err == nil {
				names[name] = child
			}
		}
		s.names[idx] = names
	}
	return names
}

// child returns the child of the element at idx bound to the Go field name.
func (s *legacySchema) child(idx int32, name string) (int32, bool) {
	child, ok := s.childNames(idx)[name]
	if !ok {
		return noElement, false
	}
	return child, true
}

func typeNeedsLegacyListUnwrap(sh *parquet.SchemaHandler, t reflect.Type) bool {
	if sh == nil || len(sh.SchemaElements) == 0 || t == nil {
		return false
	}
	return typeNeedsUnwrapAt(newLegacySchema(sh), 0, t)
}

func unwrapLegacyLists(sh *parquet.SchemaHandler, row any) any {
	if sh == nil || len(sh.SchemaElements) == 0 || row == nil {
		return row
	}
	return adaptLegacyListValue(newLegacySchema(sh), 0, reflect.ValueOf(row))
}

func isThreeLevelList(s *legacySchema, idx int32) (string, int32, bool) {
	if idx < 0 || int(idx) >= len(s.SchemaElements) {
		return "", noElement, false
	}
	se := s.SchemaElements[idx]
	if se.GetConvertedType() != format.ConvertedType_LIST && (se.LogicalType == nil || !se.LogicalType.IsSetLIST()) {
		return "", noElement, false
	}
	listIdx, ok := s.child(idx, "List")
	if !ok {
		return "", noElement, false
	}
	elements := s.childNames(listIdx)
	if len(elements) != 1 {
		return "", noElement, false
	}
	for elemName, elemIdx := range elements {
		return elemName, elemIdx, true
	}
	return "", noElement, false
}

func isTwoFieldMap(s *legacySchema, idx int32) (int32, int32, bool) {
	if idx < 0 || int(idx) >= len(s.SchemaElements) {
		return noElement, noElement, false
	}
	se := s.SchemaElements[idx]
	if se.GetConvertedType() != format.ConvertedType_MAP && (se.LogicalType == nil || !se.LogicalType.IsSetMAP()) {
		return noElement, noElement, false
	}
	kvIdx, ok := s.child(idx, "Key_value")
	if !ok {
		return noElement, noElement, false
	}
	keyIdx, hasKey := s.child(kvIdx, "Key")
	valIdx, hasVal := s.child(kvIdx, "Value")
	if !hasKey || !hasVal {
		return noElement, noElement, false
	}
	return keyIdx, valIdx, true
}

func isLegacyListStruct(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.NumField() == 1 &&
		t.Field(0).Type.Kind() == reflect.Slice &&
		t.Field(0).Type.Elem().Kind() != reflect.Uint8
}

// isThreeLevelListStruct reports whether t already encodes the three-level
// List -> Element wrapper shape (such as retype's listWrapper), which
// parquet.Writer marshals directly without unwrapping.
func isThreeLevelListStruct(s *legacySchema, elemIdx int32, elemName string, t reflect.Type) bool {
	if t.Field(0).Name != "List" {
		return false
	}
	elemT := t.Field(0).Type.Elem()
	for elemT.Kind() == reflect.Pointer {
		elemT = elemT.Elem()
	}
	if elemT.Kind() != reflect.Struct || elemT.NumField() != 1 || elemT.Field(0).Name != elemName {
		return false
	}
	if _, nested := s.child(elemIdx, elemName); nested {
		ft := elemT.Field(0).Type
		for ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		return ft.Kind() == reflect.Interface || ft.Kind() == reflect.Struct
	}
	return true
}

func typeNeedsUnwrapAt(s *legacySchema, idx int32, t reflect.Type) bool {
	if idx < 0 || t == nil {
		return false
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if elemName, elemIdx, ok := isThreeLevelList(s, idx); ok {
		if isLegacyListStruct(t) && !isThreeLevelListStruct(s, elemIdx, elemName, t) {
			return true
		}
		if t.Kind() == reflect.Slice {
			return typeNeedsUnwrapAt(s, elemIdx, t.Elem())
		}
		return false
	}
	if keyIdx, valIdx, ok := isTwoFieldMap(s, idx); ok {
		if t.Kind() == reflect.Map {
			return typeNeedsUnwrapAt(s, keyIdx, t.Key()) || typeNeedsUnwrapAt(s, valIdx, t.Elem())
		}
		return false
	}
	switch t.Kind() {
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return false
		}
		return typeNeedsUnwrapAt(s, idx, t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			field := t.Field(i)
			if !field.IsExported() {
				continue
			}
			if childIdx, ok := s.child(idx, field.Name); ok && typeNeedsUnwrapAt(s, childIdx, field.Type) {
				return true
			}
		}
	}
	return false
}

func adaptLegacyListValue(s *legacySchema, idx int32, v reflect.Value) any {
	if !v.IsValid() {
		return nil
	}
	if v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil
		}
		return adaptLegacyListValue(s, idx, v.Elem())
	}
	if !typeNeedsUnwrapAt(s, idx, v.Type()) {
		return v.Interface()
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		return adaptLegacyListValue(s, idx, v.Elem())
	}
	if elemName, elemIdx, ok := isThreeLevelList(s, idx); ok {
		return adaptListValue(s, elemName, elemIdx, v)
	}
	if _, valIdx, ok := isTwoFieldMap(s, idx); ok && v.Kind() == reflect.Map {
		return adaptMapValue(s, valIdx, v)
	}
	switch v.Kind() {
	case reflect.Slice:
		return adaptSliceValue(s, idx, v)
	case reflect.Struct:
		return adaptStructValue(s, idx, v)
	}
	return v.Interface()
}

func adaptListValue(s *legacySchema, elemName string, elemIdx int32, v reflect.Value) any {
	if isLegacyListStruct(v.Type()) && !isThreeLevelListStruct(s, elemIdx, elemName, v.Type()) {
		v = v.Field(0)
	}
	if !typeNeedsUnwrapAt(s, elemIdx, v.Type().Elem()) {
		return v.Interface()
	}
	return adaptSliceValue(s, elemIdx, v)
}

func adaptMapValue(s *legacySchema, valIdx int32, v reflect.Value) any {
	if v.IsNil() {
		return v.Interface()
	}
	out := reflect.MakeMapWithSize(reflect.MapOf(v.Type().Key(), reflect.TypeFor[any]()), v.Len())
	iter := v.MapRange()
	for iter.Next() {
		if val := adaptLegacyListValue(s, valIdx, iter.Value()); val == nil {
			out.SetMapIndex(iter.Key(), reflect.Zero(reflect.TypeFor[any]()))
		} else {
			out.SetMapIndex(iter.Key(), reflect.ValueOf(val))
		}
	}
	return out.Interface()
}

func adaptSliceValue(s *legacySchema, elemIdx int32, v reflect.Value) any {
	out := make([]any, v.Len())
	for i := range v.Len() {
		out[i] = adaptLegacyListValue(s, elemIdx, v.Index(i))
	}
	return out
}

func adaptStructValue(s *legacySchema, idx int32, v reflect.Value) any {
	m := make(map[string]any, v.NumField())
	for i := range v.NumField() {
		field := v.Type().Field(i)
		if !field.IsExported() {
			continue
		}
		childIdx, ok := s.child(idx, field.Name)
		if !ok {
			continue
		}
		m[field.Name] = adaptLegacyListValue(s, childIdx, v.Field(i))
	}
	return m
}
