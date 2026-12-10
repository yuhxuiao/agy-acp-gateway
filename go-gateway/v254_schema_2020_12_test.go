package main

import (
	"encoding/json"
	"math"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestV254Schema202012_PrefixItemsAndTupleItemsRepair(t *testing.T) {
	t.Run("zod_v4_prefixItems_plus_items_false_and_determinism", func(t *testing.T) {
		build := func() map[string]any {
			return map[string]any{
				"type": "array",
				"prefixItems": []any{
					map[string]any{"type": "number", "title": "x", "minimum": 0},
					map[string]any{"type": "number", "title": "y"},
				},
				"items":    false,
				"minItems": 2,
				"maxItems": 2,
			}
		}
		var baseline []byte
		for i := 0; i < 100; i++ {
			clean := sanitizeSchemaNode(build()).(map[string]any)
			if _, hasPrefix := clean["prefixItems"]; hasPrefix {
				t.Fatalf("iter %d: prefixItems must be stripped, got %+v", i, clean)
			}
			items, ok := clean["items"].(map[string]any)
			if !ok {
				t.Fatalf("iter %d: expected items collapsed to schema object, got %T (%+v)", i, clean["items"], clean["items"])
			}
			if items["type"] != "number" || items["minimum"] != 0 {
				t.Fatalf("iter %d: unexpected collapsed items schema: %+v", i, items)
			}
			if _, hasTitle := items["title"]; hasTitle {
				t.Fatalf("iter %d: expected inner title stripped from collapsed prefixItems subschema: %+v", i, items)
			}
			if clean["minItems"] != 2 || clean["maxItems"] != 2 {
				t.Fatalf("iter %d: expected minItems/maxItems preserved, got %+v", i, clean)
			}
			b, err := json.Marshal(clean)
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				baseline = b
			} else if string(b) != string(baseline) {
				t.Fatalf("iter %d: non-deterministic output: got %s want %s", i, b, baseline)
			}
		}
	})

	t.Run("prefixItems_skips_null_and_handles_missing_items", func(t *testing.T) {
		raw := map[string]any{
			"type": "array",
			"prefixItems": []any{
				map[string]any{"type": "null"},
				map[string]any{"type": "integer", "minimum": 1},
			},
		}
		clean := sanitizeSchemaNode(raw).(map[string]any)
		items, ok := clean["items"].(map[string]any)
		if !ok || items["type"] != "integer" || items["minimum"] != 1 {
			t.Fatalf("expected missing items filled from first non-null prefixItems, got %+v", clean)
		}
	})

	t.Run("prefixItems_all_null_plus_items_false_falls_back_to_string", func(t *testing.T) {
		raw := map[string]any{
			"type":        "array",
			"prefixItems": []any{map[string]any{"type": "null"}},
			"items":       false,
		}
		clean := sanitizeSchemaNode(raw).(map[string]any)
		items, ok := clean["items"].(map[string]any)
		if !ok || items["type"] != "string" {
			t.Fatalf("expected fallback {type:string}, got %+v", clean)
		}
	})

	t.Run("prefixItems_with_explicit_schema_items_keeps_items", func(t *testing.T) {
		raw := map[string]any{
			"type":        "array",
			"prefixItems": []any{map[string]any{"type": "number"}},
			"items":       map[string]any{"type": "boolean"},
		}
		clean := sanitizeSchemaNode(raw).(map[string]any)
		items, ok := clean["items"].(map[string]any)
		if !ok || items["type"] != "boolean" {
			t.Fatalf("expected explicit object items preserved, got %+v", clean)
		}
	})

	t.Run("draft04_07_array_form_tuple_items_repaired", func(t *testing.T) {
		raw := map[string]any{
			"type": "array",
			"items": []any{
				map[string]any{"type": "null"},
				map[string]any{"type": "number", "description": "x coordinate", "exclusiveMinimum": true},
				map[string]any{"type": "number", "description": "y coordinate"},
			},
		}
		clean := sanitizeSchemaNode(raw).(map[string]any)
		items, ok := clean["items"].(map[string]any)
		if !ok {
			t.Fatalf("expected array-form items repaired to single object, got %T (%+v)", clean["items"], clean["items"])
		}
		if items["type"] != "number" || items["description"] != "x coordinate" {
			t.Fatalf("unexpected repaired items: %+v", items)
		}
		if _, hasExcl := items["exclusiveMinimum"]; hasExcl {
			t.Fatalf("expected nested boolean exclusiveMinimum stripped: %+v", items)
		}

		// []map[string]any tuple form
		rawTyped := map[string]any{
			"type": "array",
			"items": []map[string]any{
				{"type": "integer"},
				{"type": "string"},
			},
		}
		cleanTyped := sanitizeSchemaNode(rawTyped).(map[string]any)
		if itemsTyped, ok := cleanTyped["items"].(map[string]any); !ok || itemsTyped["type"] != "integer" {
			t.Fatalf("expected []map[string]any items repaired to integer schema, got %+v", cleanTyped)
		}

		// empty array-form items -> fallback {"type":"string"}
		cleanEmpty := sanitizeSchemaNode(map[string]any{"type": "array", "items": []any{}}).(map[string]any)
		if itemsEmpty, ok := cleanEmpty["items"].(map[string]any); !ok || itemsEmpty["type"] != "string" {
			t.Fatalf("expected empty array items fallback to string, got %+v", cleanEmpty)
		}
	})

	t.Run("items_boolean_true_kept_false_repaired_invalid_dropped", func(t *testing.T) {
		cleanTrue := sanitizeSchemaNode(map[string]any{"type": "array", "items": true}).(map[string]any)
		if cleanTrue["items"] != true {
			t.Fatalf("expected items:true preserved, got %+v", cleanTrue)
		}

		cleanFalseArr := sanitizeSchemaNode(map[string]any{"type": "array", "items": false}).(map[string]any)
		if items, ok := cleanFalseArr["items"].(map[string]any); !ok || items["type"] != "string" {
			t.Fatalf("expected standalone items:false on array replaced with {type:string}, got %+v", cleanFalseArr)
		}

		cleanFalseObj := sanitizeSchemaNode(map[string]any{"type": "object", "items": false}).(map[string]any)
		if _, hasItems := cleanFalseObj["items"]; hasItems {
			t.Fatalf("expected items:false on object dropped, got %+v", cleanFalseObj)
		}

		cleanInvalid := sanitizeSchemaNode(map[string]any{"type": "array", "items": "not-a-schema"}).(map[string]any)
		if items, ok := cleanInvalid["items"].(map[string]any); !ok || items["type"] != "string" {
			t.Fatalf("expected invalid scalar items replaced with {type:string}, got %+v", cleanInvalid)
		}
	})
}

func TestV254Schema202012_ExclusiveMinMaxAndValidationKeywords(t *testing.T) {
	t.Run("draft04_boolean_exclusive_bounds_dropped_numeric_kept", func(t *testing.T) {
		draft04 := map[string]any{
			"type":             "number",
			"minimum":          0,
			"maximum":          100,
			"exclusiveMinimum": true,
			"exclusiveMaximum": false,
		}
		clean04 := sanitizeSchemaNode(draft04).(map[string]any)
		if clean04["minimum"] != 0 || clean04["maximum"] != 100 {
			t.Fatalf("expected minimum/maximum kept, got %+v", clean04)
		}
		if _, has := clean04["exclusiveMinimum"]; has {
			t.Fatalf("expected boolean exclusiveMinimum stripped, got %+v", clean04)
		}
		if _, has := clean04["exclusiveMaximum"]; has {
			t.Fatalf("expected boolean exclusiveMaximum stripped, got %+v", clean04)
		}

		draft2020 := map[string]any{
			"type":             "number",
			"exclusiveMinimum": json.Number("0"),
			"exclusiveMaximum": 99.5,
			"multipleOf":       json.Number("0.5"),
		}
		clean2020 := sanitizeSchemaNode(draft2020).(map[string]any)
		if clean2020["exclusiveMinimum"] != json.Number("0") || clean2020["exclusiveMaximum"] != 99.5 || clean2020["multipleOf"] != json.Number("0.5") {
			t.Fatalf("expected valid Draft 2020-12 numeric bounds preserved verbatim, got %+v", clean2020)
		}
	})

	t.Run("invalid_numeric_integer_bool_string_validation_keywords_dropped", func(t *testing.T) {
		bad := map[string]any{
			"type":             "string",
			"multipleOf":       0,
			"minimum":          math.NaN(),
			"maximum":          math.Inf(1),
			"exclusiveMinimum": "5",
			"exclusiveMaximum": map[string]any{"v": 1},
			"minLength":        -1,
			"maxLength":        1.5,
			"minItems":         json.Number("10.00000000000000001"),
			"maxItems":         "10",
			"minProperties":    json.Number("-2"),
			"maxProperties":    true,
			"minContains":      math.NaN(),
			"maxContains":      nil,
			"uniqueItems":      "true",
			"deprecated":       1,
			"readOnly":         "yes",
			"writeOnly":        nil,
			"description":      12345,
			"format":           []any{"date-time"},
			"$comment":         true,
			"contentEncoding":  42,
			"contentMediaType": map[string]any{},
		}
		clean := sanitizeSchemaNode(bad).(map[string]any)
		want := map[string]any{"type": "string"}
		if !reflect.DeepEqual(clean, want) {
			t.Fatalf("expected all invalid validation keywords stripped:\n got:  %#v\n want: %#v", clean, want)
		}
	})

	t.Run("negative_multipleOf_and_malformed_json_number_dropped", func(t *testing.T) {
		bad := map[string]any{
			"type":       "number",
			"multipleOf": -2.5,
			"minimum":    json.Number("NaN"),
			"maximum":    json.Number("01"),
		}
		clean := sanitizeSchemaNode(bad).(map[string]any)
		if len(clean) != 1 || clean["type"] != "number" {
			t.Fatalf("expected malformed numeric constraints dropped, got %#v", clean)
		}
	})

	t.Run("valid_integer_and_meta_keywords_preserved", func(t *testing.T) {
		valid := map[string]any{
			"type":             "array",
			"items":            map[string]any{"type": "string", "minLength": 0, "maxLength": json.Number("64"), "format": "uri"},
			"minItems":         0,
			"maxItems":         float64(10),
			"minProperties":    json.Number("0"),
			"maxProperties":    json.Number("10.0"),
			"minContains":      uint(1),
			"maxContains":      int64(3),
			"uniqueItems":      true,
			"deprecated":       false,
			"readOnly":         true,
			"writeOnly":        false,
			"description":      "Valid constraints",
			"$comment":         "keep comment",
			"contentEncoding":  "base64",
			"contentMediaType": "application/json",
		}
		clean := sanitizeSchemaNode(valid).(map[string]any)
		for k := range valid {
			if _, ok := clean[k]; !ok {
				t.Fatalf("valid Draft 2020-12 keyword %q was unexpectedly dropped: %+v", k, clean)
			}
		}
	})
}

func TestV254Schema202012_TypeValidationAndCoercion(t *testing.T) {
	cases := []struct {
		name string
		in   map[string]any
		want string
	}{
		{"simple_string", map[string]any{"type": "string"}, "string"},
		{"simple_null", map[string]any{"type": "null"}, "null"},
		{"simple_integer", map[string]any{"type": "integer"}, "integer"},
		{"uppercase_string", map[string]any{"type": "STRING"}, "string"},
		{"alias_int", map[string]any{"type": "int"}, "integer"},
		{"alias_INT64", map[string]any{"type": "INT64"}, "integer"},
		{"alias_float", map[string]any{"type": "Float"}, "number"},
		{"alias_bool", map[string]any{"type": "BOOL"}, "boolean"},
		{"alias_str", map[string]any{"type": "str"}, "string"},
		{"slice_any_nullable", map[string]any{"type": []any{"null", "number"}}, "number"},
		{"slice_any_alias", map[string]any{"type": []any{"null", "bogus", "INT"}}, "integer"},
		{"slice_string_nullable", map[string]any{"type": []string{"null", "boolean"}}, "boolean"},
		{"slice_string_alias", map[string]any{"type": []string{"null", "float"}}, "number"},
		{"invalid_string_fallback_string", map[string]any{"type": "any"}, "string"},
		{"invalid_int_fallback_string", map[string]any{"type": 123}, "string"},
		{"invalid_slice_null_only_fallback_string", map[string]any{"type": []string{"null"}}, "string"},
		{"invalid_with_properties_fallback_object", map[string]any{
			"type":       "custom_obj",
			"properties": map[string]any{"a": map[string]any{"type": "string"}},
		}, "object"},
		{"invalid_bool_with_properties_fallback_object", map[string]any{
			"type":       true,
			"properties": map[string]any{"a": map[string]any{"type": "string"}},
		}, "object"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clean := sanitizeSchemaNode(tc.in).(map[string]any)
			if got := clean["type"]; got != tc.want {
				t.Fatalf("got type=%#v want %q (full=%#v)", got, tc.want, clean)
			}
		})
	}
}

func TestV254Schema202012_MapKeywordsAndMetaSubschemas(t *testing.T) {
	t.Run("patternProperties_dependentSchemas_dependentRequired_literal_keys_guarded", func(t *testing.T) {
		raw := map[string]any{
			"type": "object",
			"patternProperties": map[string]any{
				"title":      map[string]any{"type": "string", "title": "strip inner", "exclusiveMinimum": true},
				"default":    true,
				"[invalid(":  map[string]any{"type": "string"},
				"^nonSchema": "bad",
			},
			"dependentSchemas": map[string]any{
				"title":   map[string]any{"type": "object", "properties": map[string]any{"default": map[string]any{"type": "string"}}, "title": "strip"},
				"pattern": false,
				"bad":     123,
			},
			"dependentRequired": map[string]any{
				"title":   []any{"default", "pattern", "default", 99},
				"const":   []string{"a", "b", "a"},
				"emptyOk": []any{},
				"allBad":  []any{1, 2},
				"notArr":  "oops",
			},
		}
		clean := sanitizeSchemaNode(raw).(map[string]any)

		pp, ok := clean["patternProperties"].(map[string]any)
		if !ok || len(pp) != 2 {
			t.Fatalf("unexpected patternProperties: %#v", clean["patternProperties"])
		}
		ppTitle := pp["title"].(map[string]any)
		if ppTitle["type"] != "string" {
			t.Fatalf("unexpected patternProperties['title']: %#v", ppTitle)
		}
		if _, has := ppTitle["title"]; has {
			t.Fatalf("expected inner title stripped in patternProperties['title']: %#v", ppTitle)
		}
		if _, has := ppTitle["exclusiveMinimum"]; has {
			t.Fatalf("expected inner bool exclusiveMinimum stripped: %#v", ppTitle)
		}
		if pp["default"] != true {
			t.Fatalf("expected patternProperties['default']=true, got %#v", pp["default"])
		}

		ds, ok := clean["dependentSchemas"].(map[string]any)
		if !ok || len(ds) != 2 || ds["pattern"] != false {
			t.Fatalf("unexpected dependentSchemas: %#v", clean["dependentSchemas"])
		}
		dsTitle := ds["title"].(map[string]any)
		if _, hasInnerTitle := dsTitle["title"]; hasInnerTitle {
			t.Fatalf("expected inner title stripped in dependentSchemas['title']: %#v", dsTitle)
		}
		if _, hasProp := dsTitle["properties"].(map[string]any)["default"]; !hasProp {
			t.Fatalf("expected nested literal property 'default' preserved in dependentSchemas: %#v", dsTitle)
		}

		dr, ok := clean["dependentRequired"].(map[string]any)
		if !ok || len(dr) != 3 {
			t.Fatalf("expected map[string]any with 3 valid entries, got %T %#v", clean["dependentRequired"], clean["dependentRequired"])
		}
		if !reflect.DeepEqual(dr["title"], []string{"default", "pattern"}) {
			t.Fatalf("unexpected dependentRequired['title']: %#v", dr["title"])
		}
		if !reflect.DeepEqual(dr["const"], []string{"a", "b"}) {
			t.Fatalf("unexpected dependentRequired['const']: %#v", dr["const"])
		}
		if emptySlice, okE := dr["emptyOk"].([]string); !okE || emptySlice == nil || len(emptySlice) != 0 {
			t.Fatalf("expected non-nil empty []string for emptyOk, got %#v", dr["emptyOk"])
		}
	})

	t.Run("non_map_or_empty_map_keywords_dropped", func(t *testing.T) {
		raw := map[string]any{
			"type":              "object",
			"patternProperties": map[string]any{"[bad": map[string]any{"type": "string"}},
			"dependentSchemas":  "not-a-map",
			"dependentRequired": []any{"not-a-map"},
			"properties":        "not-a-map",
			"$defs":             123,
			"definitions":       []any{},
		}
		clean := sanitizeSchemaNode(raw).(map[string]any)
		if !reflect.DeepEqual(clean, map[string]any{"type": "object"}) {
			t.Fatalf("expected all invalid map keywords dropped, got %#v", clean)
		}
	})

	t.Run("legacy_dependencies_converted_cleanly_without_overwriting_explicit", func(t *testing.T) {
		raw := map[string]any{
			"type": "object",
			"dependentRequired": map[string]any{
				"card": []any{"explicit_addr"},
			},
			"dependencies": map[string]any{
				"card":  []any{"legacy_addr"}, // must NOT overwrite explicit dependentRequired["card"]
				"title": []any{"default", "default"},
				"const": map[string]any{"type": "object", "title": "strip inner"},
				"boolS": true,
				"bad":   123,
			},
		}
		clean := sanitizeSchemaNode(raw).(map[string]any)
		if _, hasLegacy := clean["dependencies"]; hasLegacy {
			t.Fatalf("expected legacy dependencies keyword removed, got %#v", clean)
		}
		dr := clean["dependentRequired"].(map[string]any)
		if !reflect.DeepEqual(dr["card"], []string{"explicit_addr"}) {
			t.Fatalf("explicit dependentRequired overwritten by legacy dependencies: %#v", dr)
		}
		if !reflect.DeepEqual(dr["title"], []string{"default"}) {
			t.Fatalf("legacy dependencies property array not migrated cleanly: %#v", dr)
		}
		ds := clean["dependentSchemas"].(map[string]any)
		if ds["boolS"] != true {
			t.Fatalf("legacy dependencies bool schema not migrated: %#v", ds)
		}
		if _, hasTitle := ds["const"].(map[string]any)["title"]; hasTitle {
			t.Fatalf("legacy dependencies schema not sanitized: %#v", ds["const"])
		}
	})

	t.Run("meta_subschema_keywords_and_properties_entry_guards", func(t *testing.T) {
		raw := map[string]any{
			"type": "object",
			"properties": map[string]any{
				"goodObj":  map[string]any{"type": "string"},
				"goodBool": true,
				"badStr":   "string",
				"badNil":   nil,
				"badArr":   []any{"x"},
			},
			"not":              map[string]any{"type": "null", "title": "strip"},
			"if":               map[string]any{"type": "object"},
			"then":             true,
			"else":             "not-a-schema",
			"contains":         map[string]any{"type": "number", "exclusiveMinimum": true},
			"unevaluatedItems": false,
			"contentSchema":    42,
		}
		clean := sanitizeSchemaNode(raw).(map[string]any)
		props := clean["properties"].(map[string]any)
		if len(props) != 2 || props["goodBool"] != true || props["goodObj"].(map[string]any)["type"] != "string" {
			t.Fatalf("expected only object/bool properties kept, got %#v", props)
		}
		if _, hasTitle := clean["not"].(map[string]any)["title"]; hasTitle {
			t.Fatalf("expected not subschema sanitized: %#v", clean["not"])
		}
		if clean["then"] != true || clean["unevaluatedItems"] != false {
			t.Fatalf("expected boolean meta subschemas kept: %#v", clean)
		}
		if _, hasElse := clean["else"]; hasElse {
			t.Fatalf("expected invalid non-schema 'else' dropped: %#v", clean)
		}
		if _, hasCS := clean["contentSchema"]; hasCS {
			t.Fatalf("expected invalid non-schema 'contentSchema' dropped: %#v", clean)
		}
		if _, hasExcl := clean["contains"].(map[string]any)["exclusiveMinimum"]; hasExcl {
			t.Fatalf("expected contains subschema sanitized: %#v", clean["contains"])
		}
	})
}

func TestV254Schema202012_CoreURIAnchorVocabularyEnumAndRequired(t *testing.T) {
	t.Run("core_keywords_valid_vs_invalid", func(t *testing.T) {
		valid := map[string]any{
			"$id":            "https://example.com/schemas/tool.json",
			"$anchor":        "root_anchor-1.0",
			"$dynamicAnchor": "dynAnchor",
			"$vocabulary": map[string]any{
				"https://json-schema.org/draft/2020-12/vocab/core":       true,
				"https://json-schema.org/draft/2020-12/vocab/validation": true,
			},
			"type": "object",
		}
		cleanValid := sanitizeSchemaNode(valid).(map[string]any)
		if cleanValid["$id"] != "https://example.com/schemas/tool.json" {
			t.Fatalf("valid $id dropped: %#v", cleanValid)
		}
		if cleanValid["$anchor"] != "root_anchor-1.0" || cleanValid["$dynamicAnchor"] != "dynAnchor" {
			t.Fatalf("valid anchor dropped: %#v", cleanValid)
		}
		vocab, ok := cleanValid["$vocabulary"].(map[string]any)
		if !ok || len(vocab) != 2 || vocab["https://json-schema.org/draft/2020-12/vocab/core"] != true {
			t.Fatalf("valid $vocabulary dropped or malformed: %#v", cleanValid["$vocabulary"])
		}

		// Trailing empty '#' in $id is valid per Draft 2020-12 (^[^#]*#?$)
		cleanTrailing := sanitizeSchemaNode(map[string]any{"$id": "https://example.com/s.json#", "type": "string"}).(map[string]any)
		if cleanTrailing["$id"] != "https://example.com/s.json#" {
			t.Fatalf("expected trailing empty fragment $id kept, got %#v", cleanTrailing)
		}

		invalidCases := []map[string]any{
			{"$recursiveAnchor": true, "$recursiveRef": "#", "type": "object"},
			{"$id": "https://example.com/s.json#nonempty", "type": "object"},
			{"$id": "#frag", "type": "object"},
			{"$id": "#", "type": "object"},
			{"$id": "not a uri", "type": "object"},
			{"$id": 123, "type": "object"},
			{"$anchor": "1startsWithDigit", "type": "object"},
			{"$anchor": "#hashPrefix", "type": "object"},
			{"$dynamicAnchor": "bad space", "type": "object"},
			{"$dynamicAnchor": false, "type": "object"},
			{"$vocabulary": map[string]any{"relative/not-uri": true}, "type": "object"},
			{"$vocabulary": map[string]any{"https://example.com/v": "true"}, "type": "object"},
			{"$vocabulary": "not-a-map", "type": "object"},
		}
		for i, raw := range invalidCases {
			clean := sanitizeSchemaNode(raw).(map[string]any)
			if !reflect.DeepEqual(clean, map[string]any{"type": "object"}) {
				t.Fatalf("case %d: expected invalid core keyword dropped, got %#v (in=%#v)", i, clean, raw)
			}
		}
	})

	t.Run("non_array_enum_dropped_and_empty_or_nil_required_omitted_at_depth0", func(t *testing.T) {
		for i, raw := range []map[string]any{
			{"type": "string", "enum": "not-an-array"},
			{"type": "string", "enum": 42},
			{"type": "string", "enum": true},
			{"type": "string", "enum": map[string]any{"a": 1}},
		} {
			clean := sanitizeSchemaNode(raw).(map[string]any)
			if _, hasEnum := clean["enum"]; hasEnum {
				t.Fatalf("case %d: non-array enum must be dropped, got %#v", i, clean)
			}
		}

		// Untyped schema with non-array enum backfills type="string"
		cleanUntyped := sanitizeSchemaNode(map[string]any{"enum": "not-an-array"}).(map[string]any)
		if _, hasEnum := cleanUntyped["enum"]; hasEnum || cleanUntyped["type"] != "string" {
			t.Fatalf("expected non-array untyped enum dropped with type=string backfill, got %#v", cleanUntyped)
		}

		// Empty / nil / non-array required at depth==0 must NOT emit "required":null
		for i, raw := range []map[string]any{
			{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "string"}}, "required": []any{}},
			{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "string"}}, "required": []string{}},
			{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "string"}}, "required": nil},
			{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "string"}}, "required": "a"},
			{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "string"}}, "required": []any{123, true}},
		} {
			clean := sanitizeSchemaNode(raw).(map[string]any)
			if _, hasReq := clean["required"]; hasReq {
				t.Fatalf("case %d: expected empty/nil/invalid required omitted at depth==0, got %#v", i, clean)
			}
			b, err := json.Marshal(clean)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(b), `"required":null`) {
				t.Fatalf("case %d: emitted required:null in JSON: %s", i, b)
			}
		}
	})
}

func TestV254Schema202012_ByteIdenticalToolDefDigestOnValidSchemas(t *testing.T) {
	// Evict sanitizedToolsCache so we test fresh sanitization.
	sanitizedToolsCache.mu.Lock()
	sanitizedToolsCache.entries = make(map[sanitizedToolsCacheKey]sanitizedToolsCacheEntry, maxSanitizedToolsCacheEntries)
	sanitizedToolsCache.order = nil
	sanitizedToolsCache.mu.Unlock()

	validSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"query": map[string]any{
				"type":        "string",
				"description": "Search query string",
				"minLength":   1,
				"maxLength":   128,
				"format":      "uri-reference",
			},
			"score": map[string]any{
				"type":             "number",
				"minimum":          0,
				"maximum":          100,
				"exclusiveMinimum": -1,
				"exclusiveMaximum": 101,
				"multipleOf":       0.5,
			},
			"tags": map[string]any{
				"type":        "array",
				"items":       map[string]any{"type": "string"},
				"minItems":    1,
				"maxItems":    10,
				"uniqueItems": true,
			},
			"meta": map[string]any{
				"type":          "object",
				"minProperties": 1,
				"maxProperties": 5,
				"patternProperties": map[string]any{
					"^x-[a-z]+$": map[string]any{"type": "string"},
				},
				"dependentRequired": map[string][]string{
					"token": {"issuer", "audience"},
				},
				"dependentSchemas": map[string]any{
					"token": map[string]any{"type": "object"},
				},
			},
			"payload": map[string]any{
				"type":             "string",
				"contentEncoding":  "base64",
				"contentMediaType": "application/json",
				"contentSchema":    map[string]any{"type": "object"},
				"not":              map[string]any{"type": "null"},
				"readOnly":         true,
				"deprecated":       false,
				"$comment":         "preserve verbatim",
			},
			"mode": map[string]any{
				"type": "string",
				"enum": []any{"fast", "accurate"},
			},
		},
		"required": []string{"query"},
	}

	expectedBytes, err := json.Marshal(validSchema)
	if err != nil {
		t.Fatal(err)
	}
	expectedTool := ToolDef{
		Name:        "ValidRichTool",
		Description: "Rich valid Draft 2020-12 tool",
		Parameters:  validSchema,
	}
	expectedDigest := toolDefDigest(expectedTool)

	rawTools := []any{
		map[string]any{
			"name":         "ValidRichTool",
			"description":  "Rich valid Draft 2020-12 tool",
			"input_schema": validSchema,
		},
	}

	cat, fp, _ := sanitizeAndHashTools(rawTools)
	if len(cat) == 0 || cat[0].Name != "ValidRichTool" {
		t.Fatalf("unexpected catalog: %+v", cat)
	}
	gotBytes, err := json.Marshal(cat[0].Parameters)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBytes) != string(expectedBytes) {
		t.Fatalf("valid Draft 2020-12 schema JSON drifted!\n got:  %s\n want: %s", gotBytes, expectedBytes)
	}
	if gotDigest := toolDefDigest(cat[0]); gotDigest != expectedDigest {
		t.Fatalf("ToolDefDigest drifted on already-valid schema!\n got:  %s\n want: %s", gotDigest, expectedDigest)
	}

	// Verify sanitizeAndHashToolsRaw (json.Number path) produces byte-identical JSON and fingerprint.
	rawJSON, err := json.Marshal(rawTools)
	if err != nil {
		t.Fatal(err)
	}
	catRaw, fpRaw, _, err := sanitizeAndHashToolsRaw(rawJSON)
	if err != nil {
		t.Fatalf("sanitizeAndHashToolsRaw failed: %v", err)
	}
	if len(catRaw) == 0 || catRaw[0].Name != "ValidRichTool" {
		t.Fatalf("unexpected raw catalog: %+v", catRaw)
	}
	gotRawBytes, err := json.Marshal(catRaw[0].Parameters)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotRawBytes) != string(expectedBytes) {
		t.Fatalf("raw json.Number path schema JSON drifted!\n got:  %s\n want: %s", gotRawBytes, expectedBytes)
	}
	if fpRaw != fp {
		t.Fatalf("toolFp mismatch between object and raw JSON paths: %q != %q", fpRaw, fp)
	}
}

func TestV254Schema202012_EndToEndBrowserPluginToolSchema(t *testing.T) {
	// Realistic ws_plugin_ws_browser_Browser tool payload combining Zod v4 tuples
	// (prefixItems + items:false), Draft-04/07 tuple items:[...], boolean exclusiveMinimum,
	// non-standard type aliases, invalid bounds, non-array enum, and Draft 2019-09 keywords.
	browserToolJSON := []byte(`[
		{
			"name": "ws_plugin_ws_browser_Browser",
			"description": "Control browser tab, click coordinates, and extract DOM.",
			"input_schema": {
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"$id": "https://example.com/browser#invalid-frag",
				"$recursiveAnchor": true,
				"type": "object",
				"properties": {
					"action": {
						"type": "str",
						"enum": ["navigate", "click", "drag", "screenshot"]
					},
					"coordinate": {
						"type": "array",
						"description": "Viewport [x, y] coordinate pair",
						"prefixItems": [
							{"type": "number", "minimum": 0},
							{"type": "number", "minimum": 0}
						],
						"items": false,
						"minItems": 2,
						"maxItems": 2
					},
					"legacyRegion": {
						"type": "array",
						"items": [
							{"type": "int", "minimum": 0, "exclusiveMinimum": true},
							{"type": "int", "minimum": 0}
						]
					},
					"timeoutMs": {
						"type": "number",
						"minimum": 0,
						"exclusiveMinimum": true,
						"multipleOf": 0
					},
					"retries": {
						"type": ["null", "int"],
						"minimum": 0,
						"maximum": 5,
						"minLength": -3
					},
					"brokenEnum": {
						"type": "string",
						"enum": "not-an-array"
					},
					"headers": {
						"type": "object",
						"patternProperties": {
							"^[A-Za-z0-9-]+$": {"type": "string"},
							"[bad-regex": {"type": "string"}
						}
					}
				},
				"required": ["action"]
			}
		}
	]`)

	cat, _, _, err := sanitizeAndHashToolsRaw(browserToolJSON)
	if err != nil {
		t.Fatalf("sanitizeAndHashToolsRaw failed: %v", err)
	}
	if len(cat) == 0 || cat[0].Name != "ws_plugin_ws_browser_Browser" {
		t.Fatalf("unexpected catalog: %+v", cat)
	}
	// Round-trip through JSON to verify clean serialization and validate Draft 2020-12 invariants recursively.
	rawOut, err := json.Marshal(cat[0].Parameters)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(rawOut, &decoded); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}
	assertDraft202012SchemaValid(t, "$", decoded)

	props := decoded["properties"].(map[string]any)
	coord := props["coordinate"].(map[string]any)
	if _, hasPrefix := coord["prefixItems"]; hasPrefix {
		t.Fatalf("coordinate still has prefixItems: %+v", coord)
	}
	coordItems, ok := coord["items"].(map[string]any)
	if !ok || coordItems["type"] != "number" {
		t.Fatalf("coordinate.items not collapsed to number schema: %+v", coord)
	}
	if coord["minItems"] != float64(2) || coord["maxItems"] != float64(2) {
		t.Fatalf("coordinate minItems/maxItems lost: %+v", coord)
	}
	legacyItems, ok := props["legacyRegion"].(map[string]any)["items"].(map[string]any)
	if !ok || legacyItems["type"] != "integer" {
		t.Fatalf("legacyRegion.items not repaired to integer schema: %+v", props["legacyRegion"])
	}
	if _, hasExcl := legacyItems["exclusiveMinimum"]; hasExcl {
		t.Fatalf("legacyRegion.items kept boolean exclusiveMinimum: %+v", legacyItems)
	}
	timeout := props["timeoutMs"].(map[string]any)
	if _, hasExcl := timeout["exclusiveMinimum"]; hasExcl {
		t.Fatalf("timeoutMs kept boolean exclusiveMinimum: %+v", timeout)
	}
	if _, hasMult := timeout["multipleOf"]; hasMult {
		t.Fatalf("timeoutMs kept multipleOf:0: %+v", timeout)
	}
	retries := props["retries"].(map[string]any)
	if retries["type"] != "integer" {
		t.Fatalf("retries type not coerced to integer: %+v", retries)
	}
	if _, hasMinLen := retries["minLength"]; hasMinLen {
		t.Fatalf("retries kept negative minLength: %+v", retries)
	}
	if _, hasEnum := props["brokenEnum"].(map[string]any)["enum"]; hasEnum {
		t.Fatalf("brokenEnum kept non-array enum: %+v", props["brokenEnum"])
	}
	hdrPP := props["headers"].(map[string]any)["patternProperties"].(map[string]any)
	if len(hdrPP) != 1 || hdrPP["^[A-Za-z0-9-]+$"] == nil {
		t.Fatalf("headers.patternProperties did not drop invalid regex: %+v", hdrPP)
	}
}

// assertDraft202012SchemaValid recursively verifies core JSON Schema Draft 2020-12
// meta-schema invariants on a JSON-decoded schema node.
func assertDraft202012SchemaValid(t *testing.T, path string, node any) {
	t.Helper()
	switch s := node.(type) {
	case bool:
		return
	case map[string]any:
		for k, v := range s {
			childPath := path + "." + k
			switch k {
			case "type":
				ts, ok := v.(string)
				if !ok || !isValidSimpleSchemaType(ts) {
					t.Fatalf("%s: invalid Draft 2020-12 type: %#v", childPath, v)
				}
			case "items":
				switch iv := v.(type) {
				case map[string]any:
					assertDraft202012SchemaValid(t, childPath, iv)
				case bool:
					if !iv {
						t.Fatalf("%s: items must not be boolean false after sanitization", childPath)
					}
				default:
					t.Fatalf("%s: items must be schema object or true, got %T (%#v)", childPath, v, v)
				}
			case "prefixItems", "$recursiveAnchor", "$recursiveRef", "dependencies":
				t.Fatalf("%s: legacy/forbidden keyword remained in sanitized schema", childPath)
			case "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum":
				if _, ok := v.(float64); !ok {
					t.Fatalf("%s: must be finite number in Draft 2020-12, got %T (%#v)", childPath, v, v)
				}
			case "multipleOf":
				f, ok := v.(float64)
				if !ok || f <= 0 {
					t.Fatalf("%s: must be > 0 number, got %#v", childPath, v)
				}
			case "minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties", "minContains", "maxContains":
				f, ok := v.(float64)
				if !ok || f < 0 || math.Trunc(f) != f {
					t.Fatalf("%s: must be non-negative integer, got %#v", childPath, v)
				}
			case "uniqueItems", "deprecated", "readOnly", "writeOnly":
				if _, ok := v.(bool); !ok {
					t.Fatalf("%s: must be bool, got %T (%#v)", childPath, v, v)
				}
			case "description", "format", "$comment", "contentEncoding", "contentMediaType":
				if _, ok := v.(string); !ok {
					t.Fatalf("%s: must be string, got %T (%#v)", childPath, v, v)
				}
			case "enum":
				if _, ok := v.([]any); !ok {
					t.Fatalf("%s: must be array, got %T (%#v)", childPath, v, v)
				}
			case "required":
				arr, ok := v.([]any)
				if !ok || len(arr) == 0 {
					t.Fatalf("%s: must be non-empty string array, got %#v", childPath, v)
				}
				seen := make(map[string]bool, len(arr))
				for _, item := range arr {
					rs, okS := item.(string)
					if !okS || seen[rs] {
						t.Fatalf("%s: invalid or duplicate required element: %#v", childPath, arr)
					}
					seen[rs] = true
				}
			case "properties", "$defs", "definitions", "dependentSchemas":
				m, ok := v.(map[string]any)
				if !ok {
					t.Fatalf("%s: must be object map, got %T", childPath, v)
				}
				for mk, mv := range m {
					assertDraft202012SchemaValid(t, childPath+"."+mk, mv)
				}
			case "patternProperties":
				m, ok := v.(map[string]any)
				if !ok {
					t.Fatalf("%s: must be object map, got %T", childPath, v)
				}
				for mk, mv := range m {
					if _, err := regexp.Compile(mk); err != nil {
						t.Fatalf("%s: invalid regex key %q: %v", childPath, mk, err)
					}
					assertDraft202012SchemaValid(t, childPath+"."+mk, mv)
				}
			case "not", "if", "then", "else", "contains", "unevaluatedItems", "contentSchema":
				assertDraft202012SchemaValid(t, childPath, v)
			case "$id":
				str, ok := v.(string)
				if !ok || !isValidSchemaID(str) {
					t.Fatalf("%s: invalid $id: %#v", childPath, v)
				}
			case "$anchor", "$dynamicAnchor":
				str, ok := v.(string)
				if !ok || !schemaAnchorRe.MatchString(str) {
					t.Fatalf("%s: invalid anchor: %#v", childPath, v)
				}
			}
		}
	default:
		t.Fatalf("%s: schema node must be object or boolean, got %T (%#v)", path, node, node)
	}
}
