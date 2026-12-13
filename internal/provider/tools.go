package provider

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"reflect"
	"slices"
	"strings"
)

// ObjectRoot folds top-level anyOf/oneOf/allOf into a plain JSON Schema object root.
func ObjectRoot(ps map[string]any) bool {
	return objectRootIn(ps, ps, 0)
}

func objectRootIn(root, ps map[string]any, depth int) bool {
	if depth > 6 {
		return false
	}
	_, hasAny := ps["anyOf"]
	_, hasOne := ps["oneOf"]
	_, hasAll := ps["allOf"]
	if ps["type"] == "object" && !hasAny && !hasOne && !hasAll {
		return false
	}
	props, _ := ps["properties"].(map[string]any)
	if props == nil {
		props = map[string]any{}
	}
	reqSet := map[string]bool{}
	var required []any
	if r, ok := ps["required"].([]any); ok {
		for _, v := range r {
			if s, ok := v.(string); ok && !reqSet[s] {
				reqSet[s] = true
				required = append(required, s)
			}
		}
	}

	if allList, ok := ps["allOf"].([]any); ok {
		for _, b := range allList {
			bm := resolveLocalRef(root, b)
			if bm == nil {
				continue
			}
			objectRootIn(root, bm, depth+1)
			if bp, ok := bm["properties"].(map[string]any); ok {
				for k, v := range bp {
					if _, exists := props[k]; !exists {
						props[k] = v
					}
				}
			}
			if br, ok := bm["required"].([]any); ok {
				for _, v := range br {
					if s, ok := v.(string); ok && !reqSet[s] {
						reqSet[s] = true
						required = append(required, s)
					}
				}
			}
		}
	}

	// Track keys already defined on root or allOf so anyOf/oneOf branches never overwrite them (Magpie schema.test.mjs).
	baseKeys := make(map[string]bool, len(props))
	for k := range props {
		baseKeys[k] = true
	}

	for _, unionKey := range []string{"anyOf", "oneOf"} {
		branches, ok := ps[unionKey].([]any)
		if !ok || len(branches) == 0 {
			continue
		}
		var branchReqs []map[string]bool
		for _, b := range branches {
			bm := resolveLocalRef(root, b)
			if bm == nil {
				continue
			}
			objectRootIn(root, bm, depth+1)
			bp, ok := bm["properties"].(map[string]any)
			if !ok && bm["type"] != "object" {
				continue
			}
			for k, v := range bp {
				if baseKeys[k] {
					continue
				}
				if existing, exists := props[k]; !exists {
					props[k] = v
				} else if !reflect.DeepEqual(existing, v) {
					props[k] = mergePropSchemas(existing, v)
				}
			}
			rs := map[string]bool{}
			if br, ok := bm["required"].([]any); ok {
				for _, v := range br {
					if s, ok := v.(string); ok {
						rs[s] = true
					}
				}
			}
			branchReqs = append(branchReqs, rs)
		}
		if len(branchReqs) > 0 {
			for _, k := range slices.Sorted(maps.Keys(branchReqs[0])) {
				inAll := true
				for _, rs := range branchReqs[1:] {
					if !rs[k] {
						inAll = false
						break
					}
				}
				if inAll && !reqSet[k] {
					reqSet[k] = true
					required = append(required, k)
				}
			}
		}
	}

	delete(ps, "anyOf")
	delete(ps, "oneOf")
	delete(ps, "allOf")
	ps["type"] = "object"
	ps["properties"] = props
	if len(required) > 0 {
		ps["required"] = required
	}
	return true
}

func mergePropSchemas(a, b any) map[string]any {
	var alts []any
	addUnique := func(x any) {
		if xm, ok := x.(map[string]any); ok {
			if sub, ok := xm["anyOf"].([]any); ok && len(xm) == 1 {
				for _, e := range sub {
					dup := false
					for _, prev := range alts {
						if reflect.DeepEqual(prev, e) {
							dup = true
							break
						}
					}
					if !dup {
						alts = append(alts, e)
					}
				}
				return
			}
		}
		for _, prev := range alts {
			if reflect.DeepEqual(prev, x) {
				return
			}
		}
		alts = append(alts, x)
	}
	addUnique(a)
	addUnique(b)
	return map[string]any{"anyOf": alts}
}

func resolveLocalRef(root map[string]any, raw any) map[string]any {
	bm, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	ref, _ := bm["$ref"].(string)
	var containerKey, name string
	switch {
	case strings.HasPrefix(ref, "#/$defs/"):
		containerKey = "$defs"
		name = strings.TrimPrefix(ref, "#/$defs/")
	case strings.HasPrefix(ref, "#/definitions/"):
		containerKey = "definitions"
		name = strings.TrimPrefix(ref, "#/definitions/")
	default:
		return bm
	}
	defs, _ := root[containerKey].(map[string]any)
	if target, ok := defs[name].(map[string]any); ok {
		// Shallow-clone so unfolding nested anyOf/oneOf never mutates shared $defs/definitions.
		clone := make(map[string]any, len(target))
		for k, v := range target {
			clone[k] = v
		}
		if properties, ok := target["properties"].(map[string]any); ok {
			clone["properties"] = maps.Clone(properties)
		}
		return clone
	}
	return bm
}

// FlatName gives namespaced tools a stable name within the 64-byte limit.
func FlatName(namespace, name string) string {
	flat := namespace + "__" + name
	if len(flat) <= 64 {
		return flat
	}
	sum := sha256.Sum256([]byte(namespace + "\x00" + name))
	return flat[:55] + "_" + hex.EncodeToString(sum[:4])
}
