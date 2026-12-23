package io

import (
	"reflect"

	"github.com/parquet-tools/parquet"
	"github.com/parquet-tools/parquet/format"
)

func typeNeedsLegacyListUnwrap(sh *parquet.SchemaHandler, t reflect.Type) bool {
	if sh == nil || sh.PathMap == nil || t == nil {
		return false
	}
	return typeNeedsUnwrapAt(sh, sh.PathMap, t)
}

func unwrapLegacyLists(sh *parquet.SchemaHandler, row any) any {
	if sh == nil || sh.PathMap == nil || row == nil {
		return row
	}
	return adaptLegacyListValue(sh, sh.PathMap, reflect.ValueOf(row))
}

func isThreeLevelList(sh *parquet.SchemaHandler, pm *parquet.PathMapType) (string, *parquet.PathMapType, bool) {
	idx, ok := sh.MapIndex[pm.Path]
	if !ok || idx < 0 || int(idx) >= len(sh.SchemaElements) {
		return "", nil, false
	}
	se := sh.SchemaElements[idx]
	if se.GetConvertedType() != format.ConvertedType_LIST && (se.LogicalType == nil || !se.LogicalType.IsSetLIST()) {
		return "", nil, false
	}
	listPM, ok := pm.Children["List"]
	if !ok || len(listPM.Children) != 1 {
		return "", nil, false
	}
	for elemName, elemPM := range listPM.Children {
		return elemName, elemPM, true
	}
	return "", nil, false
}

func isTwoFieldMap(sh *parquet.SchemaHandler, pm *parquet.PathMapType) (*parquet.PathMapType, *parquet.PathMapType, bool) {
	idx, ok := sh.MapIndex[pm.Path]
	if !ok || idx < 0 || int(idx) >= len(sh.SchemaElements) {
		return nil, nil, false
	}
	se := sh.SchemaElements[idx]
	if se.GetConvertedType() != format.ConvertedType_MAP && (se.LogicalType == nil || !se.LogicalType.IsSetMAP()) {
		return nil, nil, false
	}
	kvPM, ok := pm.Children["Key_value"]
	if !ok {
		return nil, nil, false
	}
	keyPM, hasKey := kvPM.Children["Key"]
	valPM, hasVal := kvPM.Children["Value"]
	if !hasKey || !hasVal {
		return nil, nil, false
	}
	return keyPM, valPM, true
}

func isLegacyListStruct(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.NumField() == 1 &&
		t.Field(0).Type.Kind() == reflect.Slice &&
		t.Field(0).Type.Elem().Kind() != reflect.Uint8
}

// isThreeLevelListStruct reports whether t already encodes the three-level
// List -> Element wrapper shape (such as retype's listWrapper), which
// parquet.Writer marshals directly without unwrapping.
func isThreeLevelListStruct(elemPM *parquet.PathMapType, elemName string, t reflect.Type) bool {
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
	if _, nested := elemPM.Children[elemName]; nested {
		ft := elemT.Field(0).Type
		for ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		return ft.Kind() == reflect.Interface || ft.Kind() == reflect.Struct
	}
	return true
}

func typeNeedsUnwrapAt(sh *parquet.SchemaHandler, pm *parquet.PathMapType, t reflect.Type) bool {
	if pm == nil || t == nil {
		return false
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if elemName, elemPM, ok := isThreeLevelList(sh, pm); ok {
		if isLegacyListStruct(t) && !isThreeLevelListStruct(elemPM, elemName, t) {
			return true
		}
		if t.Kind() == reflect.Slice {
			return typeNeedsUnwrapAt(sh, elemPM, t.Elem())
		}
		return false
	}
	if keyPM, valPM, ok := isTwoFieldMap(sh, pm); ok {
		if t.Kind() == reflect.Map {
			return typeNeedsUnwrapAt(sh, keyPM, t.Key()) || typeNeedsUnwrapAt(sh, valPM, t.Elem())
		}
		return false
	}
	switch t.Kind() {
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return false
		}
		return typeNeedsUnwrapAt(sh, pm, t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			field := t.Field(i)
			if !field.IsExported() {
				continue
			}
			if childPM, ok := pm.Children[field.Name]; ok && typeNeedsUnwrapAt(sh, childPM, field.Type) {
				return true
			}
		}
	}
	return false
}

func adaptLegacyListValue(sh *parquet.SchemaHandler, pm *parquet.PathMapType, v reflect.Value) any {
	if !v.IsValid() {
		return nil
	}
	if v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil
		}
		return adaptLegacyListValue(sh, pm, v.Elem())
	}
	if !typeNeedsUnwrapAt(sh, pm, v.Type()) {
		return v.Interface()
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		return adaptLegacyListValue(sh, pm, v.Elem())
	}
	if elemName, elemPM, ok := isThreeLevelList(sh, pm); ok {
		return adaptListValue(sh, elemName, elemPM, v)
	}
	if _, valPM, ok := isTwoFieldMap(sh, pm); ok && v.Kind() == reflect.Map {
		return adaptMapValue(sh, valPM, v)
	}
	switch v.Kind() {
	case reflect.Slice:
		return adaptSliceValue(sh, pm, v)
	case reflect.Struct:
		return adaptStructValue(sh, pm, v)
	}
	return v.Interface()
}

func adaptListValue(sh *parquet.SchemaHandler, elemName string, elemPM *parquet.PathMapType, v reflect.Value) any {
	if isLegacyListStruct(v.Type()) && !isThreeLevelListStruct(elemPM, elemName, v.Type()) {
		v = v.Field(0)
	}
	if !typeNeedsUnwrapAt(sh, elemPM, v.Type().Elem()) {
		return v.Interface()
	}
	return adaptSliceValue(sh, elemPM, v)
}

func adaptMapValue(sh *parquet.SchemaHandler, valPM *parquet.PathMapType, v reflect.Value) any {
	if v.IsNil() {
		return v.Interface()
	}
	out := reflect.MakeMapWithSize(reflect.MapOf(v.Type().Key(), reflect.TypeFor[any]()), v.Len())
	iter := v.MapRange()
	for iter.Next() {
		if val := adaptLegacyListValue(sh, valPM, iter.Value()); val == nil {
			out.SetMapIndex(iter.Key(), reflect.Zero(reflect.TypeFor[any]()))
		} else {
			out.SetMapIndex(iter.Key(), reflect.ValueOf(val))
		}
	}
	return out.Interface()
}

func adaptSliceValue(sh *parquet.SchemaHandler, elemPM *parquet.PathMapType, v reflect.Value) any {
	out := make([]any, v.Len())
	for i := range v.Len() {
		out[i] = adaptLegacyListValue(sh, elemPM, v.Index(i))
	}
	return out
}

func adaptStructValue(sh *parquet.SchemaHandler, pm *parquet.PathMapType, v reflect.Value) any {
	m := make(map[string]any, v.NumField())
	for i := range v.NumField() {
		field := v.Type().Field(i)
		if !field.IsExported() {
			continue
		}
		childPM, ok := pm.Children[field.Name]
		if !ok {
			continue
		}
		m[field.Name] = adaptLegacyListValue(sh, childPM, v.Field(i))
	}
	return m
}
