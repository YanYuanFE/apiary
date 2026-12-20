package gateway

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"

	"github.com/apiary-dev/apiary/internal/guard"
)

type wireObject map[string]json.RawMessage

// The stdlib validates the entire object. Walk just its structural bytes
// to index fields in the caller's immutable slice, without asking a JSON
// unmarshaler to retain its input. As with json.Unmarshal, the last key wins.
func objectView(raw []byte) wireObject {
	if !json.Valid(raw) {
		return nil
	}
	raw = bytes.TrimSpace(raw)
	if raw[0] != '{' {
		return nil
	}
	fields := make(wireObject)
	start, depth := 1, 0
	var key string
	for i := 1; i < len(raw); i++ {
		switch raw[i] {
		case '"':
			i = quotedEnd(raw, i)
		case '{', '[':
			depth++
		case ':':
			if depth == 0 {
				if json.Unmarshal(raw[start:i], &key) != nil {
					return nil
				}
				start = i + 1
			}
		case '}', ']', ',':
			if depth == 0 {
				if v := bytes.TrimSpace(raw[start:i]); len(v) != 0 {
					fields[key] = v[:len(v):len(v)]
				}
				start = i + 1
			} else if raw[i] != ',' {
				depth--
			}
		}
	}
	return fields
}

// s is valid JSON and i points to a string's opening quote.
func quotedEnd(s []byte, i int) int {
	for {
		i += 1 + bytes.IndexByte(s[i+1:], '"')
		j := i
		for s[j-1] == '\\' {
			j--
		}
		if (i-j)%2 == 0 {
			return i
		}
	}
}

// Post bodies use the same string escaping and whitespace as json.Marshal
// of RawMessages. Bound growth before allocating, even for all-HTML input.
func (o wireObject) encodePOST(hold *bodyReservation) ([]byte, error) {
	keys := slices.Sorted(maps.Keys(o))
	names := make([][]byte, len(keys))
	n := int64(2 + max(0, len(keys)-1))
	for i, k := range keys {
		names[i], _ = json.Marshal(k)
		raw := o[k]
		n += int64(len(names[i]) + 1 + len(raw))
		for _, c := range []byte{'<', '>', '&'} {
			n += 5 * int64(bytes.Count(raw, []byte{c}))
		}
		n += 3 * int64(bytes.Count(raw, []byte("\u2028"))+bytes.Count(raw, []byte("\u2029")))
	}
	if n > guard.MaxRequestBytes {
		return nil, errBodySize
	}
	if hold != nil {
		if err := hold.reserve(n); err != nil {
			return nil, err
		}
	}
	dst := bytes.NewBuffer(make([]byte, 0, n))
	dst.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			dst.WriteByte(',')
		}
		dst.Write(names[i])
		dst.WriteByte(':')
		appendWireValue(dst, o[k])
	}
	dst.WriteByte('}')
	return dst.Bytes(), nil
}

func appendWireValue(dst *bytes.Buffer, raw []byte) {
	start := 0
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case ' ', '\t', '\r', '\n':
			dst.Write(raw[start:i])
			start = i + 1
		case '"':
			end := quotedEnd(raw, i)
			quoted := raw[i : end+1]
			if bytes.IndexByte(quoted, '<') >= 0 || bytes.IndexByte(quoted, '>') >= 0 || bytes.IndexByte(quoted, '&') >= 0 || bytes.IndexByte(quoted, 0xe2) >= 0 {
				dst.Write(raw[start:i])
				json.HTMLEscape(dst, quoted)
				start = end + 1
			}
			i = end
		}
	}
	dst.Write(raw[start:])
}
