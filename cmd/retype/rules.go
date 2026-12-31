package retype

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
	"go.mongodb.org/mongo-driver/v2/bson"

	pschema "github.com/hangxie/parquet-tools/schema"
)

// RuleID identifies a retype rule.
type RuleID int

const (
	// RuleInt96ToTimestamp converts INT96 columns to TIMESTAMP_NANOS.
	RuleInt96ToTimestamp RuleID = iota
	// RuleBsonToString converts BSON columns to plain strings.
	RuleBsonToString
	// RuleJsonToString removes JSON logical type from columns.
	RuleJsonToString
	// RuleFloat16ToFloat32 converts FLOAT16 columns to FLOAT32.
	RuleFloat16ToFloat32
	// RuleVariantToString converts VARIANT columns to plain strings.
	RuleVariantToString
	// RuleUuidToString converts UUID columns to plain strings.
	RuleUuidToString
	// RuleRepeatedToList converts legacy repeated primitives to LIST format.
	RuleRepeatedToList
	// RuleGeoToBinary removes GEOGRAPHY and GEOMETRY logical types.
	RuleGeoToBinary
)

// getActiveRules returns the list of rules enabled by CLI flags.
func (c Cmd) getActiveRules() []*RetypeRule {
	var rules []*RetypeRule

	if c.Int96ToTimestamp {
		rules = append(rules, RuleRegistry[RuleInt96ToTimestamp])
	}
	if c.BsonToString {
		rules = append(rules, RuleRegistry[RuleBsonToString])
	}
	if c.JsonToString {
		rules = append(rules, RuleRegistry[RuleJsonToString])
	}
	if c.Float16ToFloat32 {
		rules = append(rules, RuleRegistry[RuleFloat16ToFloat32])
	}
	if c.VariantToString {
		rules = append(rules, RuleRegistry[RuleVariantToString])
	}
	if c.UuidToString {
		rules = append(rules, RuleRegistry[RuleUuidToString])
	}
	if c.RepeatedToList {
		rules = append(rules, RuleRegistry[RuleRepeatedToList])
	}
	if c.GeoToBinary {
		rules = append(rules, RuleRegistry[RuleGeoToBinary])
	}

	return rules
}

// RetypeRule defines a transformation rule for converting Parquet column types.
// Each rule specifies how to match columns, transform their schema, and optionally convert data.
type RetypeRule struct {
	// Name is the identifier for this rule (e.g., "int96-to-timestamp")
	Name string

	// MatchSchema returns true if the schema node should be transformed by this rule
	MatchSchema func(node, parent *pschema.SchemaNode) bool

	// TransformSchema modifies the schema node in place
	TransformSchema func(*pschema.SchemaNode)

	// ConvertData converts a field value. Returns the converted value.
	// If nil, no data conversion is performed (schema-only change).
	ConvertData func(value any) (any, error)

	// TargetType is the Go type for converted fields.
	// If nil, the type remains unchanged (string to string conversions).
	TargetType reflect.Type

	// InputKind is the Go kind ConvertData accepts; reflect.Invalid (default) accepts any.
	InputKind reflect.Kind
}

// listElementWrapper wraps a primitive value for 3-level LIST structure.
type listElementWrapper struct {
	Element any `parquet:"element"`
}

// listWrapper wraps the list for 3-level LIST structure.
type listWrapper struct {
	List []listElementWrapper `parquet:"list"`
}

// RuleRegistry contains all available retype rules indexed by name.
var RuleRegistry = map[RuleID]*RetypeRule{
	RuleInt96ToTimestamp: {
		Name: "int96-to-timestamp",
		MatchSchema: func(node, parent *pschema.SchemaNode) bool {
			return node.Type != nil && *node.Type == format.Type_INT96
		},
		TransformSchema: func(node *pschema.SchemaNode) {
			node.Type = new(format.Type_INT64)
			node.LogicalType = &format.LogicalType{
				TIMESTAMP: &format.TimestampType{
					IsAdjustedToUTC: true,
					Unit: &format.TimeUnit{
						NANOS: &format.NanoSeconds{},
					},
				},
			}
			node.ConvertedType = nil
		},
		ConvertData: func(value any) (any, error) {
			s, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("expected string for INT96, got %T", value)
			}
			return int96ToNanos(s)
		},
		TargetType: reflect.TypeFor[int64](),
		InputKind:  reflect.String,
	},
	RuleBsonToString: {
		Name: "bson-to-string",
		MatchSchema: func(node, parent *pschema.SchemaNode) bool {
			return node.LogicalType != nil && node.LogicalType.IsSetBSON()
		},
		TransformSchema: func(node *pschema.SchemaNode) {
			// Remove BSON logical type, making it a plain BYTE_ARRAY (string)
			node.LogicalType = &format.LogicalType{
				STRING: &format.StringType{},
			}
			node.ConvertedType = nil
		},
		ConvertData: func(value any) (any, error) {
			s, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("expected string for BSON, got %T", value)
			}
			return bsonToJSONString(s)
		},
		TargetType: reflect.TypeFor[string](),
		InputKind:  reflect.String,
	},
	RuleJsonToString: {
		Name: "json-to-string",
		MatchSchema: func(node, parent *pschema.SchemaNode) bool {
			return node.LogicalType != nil && node.LogicalType.IsSetJSON()
		},
		TransformSchema: func(node *pschema.SchemaNode) {
			// Remove JSON logical type, making it a plain BYTE_ARRAY (string)
			node.LogicalType = &format.LogicalType{
				STRING: &format.StringType{},
			}
			node.ConvertedType = nil
		},
		ConvertData: nil, // No data conversion needed
		TargetType:  nil, // string -> string
	},
	RuleFloat16ToFloat32: {
		Name: "float16-to-float32",
		MatchSchema: func(node, parent *pschema.SchemaNode) bool {
			return node.LogicalType != nil && node.LogicalType.IsSetFLOAT16()
		},
		TransformSchema: func(node *pschema.SchemaNode) {
			node.Type = new(format.Type_FLOAT)
			node.LogicalType = nil
			node.TypeLength = nil
		},
		ConvertData: func(value any) (any, error) {
			s, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("expected string for FLOAT16, got %T", value)
			}
			if len(s) != 2 {
				return nil, fmt.Errorf("float16 requires 2 bytes, got %d", len(s))
			}
			return parquet.ConvertFloat16LogicalValue(s)
		},
		TargetType: reflect.TypeFor[float32](),
		InputKind:  reflect.String,
	},
	RuleVariantToString: {
		Name: "variant-to-string",
		MatchSchema: func(node, parent *pschema.SchemaNode) bool {
			return node.LogicalType != nil && node.LogicalType.IsSetVARIANT()
		},
		TransformSchema: func(node *pschema.SchemaNode) {
			// Remove VARIANT logical type, making it a plain BYTE_ARRAY (string)
			node.Type = new(format.Type_BYTE_ARRAY)
			node.LogicalType = &format.LogicalType{
				STRING: &format.StringType{},
			}
			node.ConvertedType = new(format.ConvertedType_UTF8)
		},
		ConvertData: func(value any) (any, error) {
			jsonData, err := json.Marshal(value)
			if err != nil {
				return nil, fmt.Errorf("failed to marshal VARIANT to JSON: %w", err)
			}
			// string rather than []byte, matching BSON, which must stay comparable for map keys
			return string(jsonData), nil
		},
		TargetType: reflect.TypeFor[string](),
	},
	RuleUuidToString: {
		Name: "uuid-to-string",
		MatchSchema: func(node, parent *pschema.SchemaNode) bool {
			return node.LogicalType != nil && node.LogicalType.IsSetUUID()
		},
		TransformSchema: func(node *pschema.SchemaNode) {
			// Remove UUID logical type, making it a plain BYTE_ARRAY (string)
			node.Type = new(format.Type_BYTE_ARRAY)
			node.LogicalType = &format.LogicalType{
				STRING: &format.StringType{},
			}
			node.ConvertedType = new(format.ConvertedType_UTF8)
			node.TypeLength = nil
		},
		ConvertData: func(value any) (any, error) {
			s, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("expected string for UUID, got %T", value)
			}
			if len(s) != 16 {
				return nil, fmt.Errorf("UUID requires 16 bytes, got %d", len(s))
			}
			b := []byte(s)
			return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
		},
		TargetType: reflect.TypeFor[string](),
		InputKind:  reflect.String,
	},
	RuleRepeatedToList: {
		Name: "repeated-to-list",
		MatchSchema: func(node, parent *pschema.SchemaNode) bool {
			// Check if parent is MAP or LIST
			if parent != nil {
				if parent.LogicalType != nil && (parent.LogicalType.IsSetMAP() || parent.LogicalType.IsSetLIST()) {
					return false
				}
				if parent.ConvertedType != nil && (*parent.ConvertedType == format.ConvertedType_MAP || *parent.ConvertedType == format.ConvertedType_LIST) {
					return false
				}
			}

			return node.RepetitionType != nil && *node.RepetitionType == format.FieldRepetitionType_REPEATED &&
				(node.ConvertedType == nil || *node.ConvertedType != format.ConvertedType_LIST) &&
				(node.LogicalType == nil || !node.LogicalType.IsSetLIST()) &&
				(node.LogicalType == nil || !node.LogicalType.IsSetMAP())
		},
		TransformSchema: func(node *pschema.SchemaNode) {
			// Force copy to avoid aliasing when appending
			inPath := node.InNamePath[:len(node.InNamePath):len(node.InNamePath)]
			exPath := node.ExNamePath[:len(node.ExNamePath):len(node.ExNamePath)]

			// Create element node (copy of original primitive)
			// Element is REQUIRED (not OPTIONAL) to match parquet-go's expected LIST structure
			element := &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Name:           "element",
					Type:           node.Type,
					TypeLength:     node.TypeLength,
					RepetitionType: new(format.FieldRepetitionType_REQUIRED),
					ConvertedType:  node.ConvertedType,
					Scale:          node.Scale,
					Precision:      node.Precision,
					FieldID:        nil, // Clear FieldID to avoid conflicts
					LogicalType:    node.LogicalType,
				},
				// Children should be nil for primitive
				InNamePath:       append(inPath, "List", "Element"),
				ExNamePath:       append(exPath, "list", "element"),
				Encoding:         node.Encoding,
				CompressionCodec: node.CompressionCodec,
				OmitStats:        node.OmitStats,
			}

			// Create list node (repeated group)
			list := &pschema.SchemaNode{
				SchemaElement: format.SchemaElement{
					Name:           "list",
					RepetitionType: new(format.FieldRepetitionType_REPEATED),
				},
				Children:   []*pschema.SchemaNode{element},
				InNamePath: append(inPath, "List"),
				ExNamePath: append(exPath, "list"),
			}

			// Transform original node to LIST Group
			node.Type = nil
			node.TypeLength = nil
			node.RepetitionType = new(format.FieldRepetitionType_REQUIRED)
			node.ConvertedType = new(format.ConvertedType_LIST)
			node.LogicalType = &format.LogicalType{LIST: &format.ListType{}}
			node.Children = []*pschema.SchemaNode{list}

			// Clear leaf properties from the group node
			node.Scale = nil
			node.Precision = nil
			node.FieldID = nil
			node.Encoding = ""
			node.CompressionCodec = ""
			node.OmitStats = ""
		},
		// ConvertData is needed to restructure the data into 3-level LIST format.
		ConvertData: func(value any) (any, error) {
			val := reflect.ValueOf(value)
			if val.Kind() != reflect.Slice {
				return nil, fmt.Errorf("expected slice for repeated field, got %T", value)
			}
			if val.IsNil() {
				return nil, nil
			}

			// Create slice of elements
			list := make([]listElementWrapper, val.Len())
			for i := range val.Len() {
				list[i] = listElementWrapper{
					Element: val.Index(i).Interface(),
				}
			}

			// Wrap in 3-level structure: Field -> List -> Element
			return listWrapper{
				List: list,
			}, nil
		},
		TargetType: reflect.TypeFor[listWrapper](),
		InputKind:  reflect.Slice,
	},
	RuleGeoToBinary: {
		Name: "geo-to-binary",

		MatchSchema: func(node, parent *pschema.SchemaNode) bool {
			return node.LogicalType != nil && (node.LogicalType.IsSetGEOMETRY() || node.LogicalType.IsSetGEOGRAPHY())
		},
		TransformSchema: func(node *pschema.SchemaNode) {
			node.LogicalType = nil
			node.ConvertedType = nil
		},
		ConvertData: nil,
		TargetType:  nil,
	},
}

// applyRule transforms matching schema nodes and returns the full paths of the columns it matched.
func applyRule(s, parent *pschema.SchemaNode, match func(node, parent *pschema.SchemaNode) bool, transform func(*pschema.SchemaNode)) map[string]struct{} {
	matchedFields := make(map[string]struct{})

	// Process this node if it matches
	if match(s, parent) {
		transform(s)
		if len(s.InNamePath) > 1 {
			matchedFields[nodePath(s)] = struct{}{}
		}
	}

	// Recursively process children
	for _, child := range s.Children {
		maps.Copy(matchedFields, applyRule(child, s, match, transform))
	}

	return matchedFields
}

// int96ToNanos converts an INT96 encoded string to nanoseconds since epoch.
func int96ToNanos(value string) (any, error) {
	timestamp, err := parquet.INT96ToTime(value)
	if err != nil {
		return nil, fmt.Errorf("INT96 conversion failed: %w", err)
	}
	nanos, err := parquet.TimeToTIMESTAMP_NANOS(timestamp, true)
	if err != nil {
		return nil, fmt.Errorf("INT96 conversion failed: %w", err)
	}
	return nanos, nil
}

// bsonToJSONString converts BSON binary data to a JSON string.
func bsonToJSONString(value string) (any, error) {
	bsonData := []byte(value)
	var doc bson.M
	if err := bson.Unmarshal(bsonData, &doc); err != nil {
		return nil, fmt.Errorf("failed to unmarshal BSON: %w", err)
	}
	jsonData, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal to JSON: %w", err)
	}
	// string rather than []byte: a BSON column can sit in a map key, even inside a struct key,
	// and Go map keys must be comparable, which []byte never is
	return string(jsonData), nil
}
