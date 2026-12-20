// Package quality runs isolated Codex account probes. The embedded assessment and
// grading rules are adapted from FibonaAI/llm-mini-bench 536940c (MIT, see
// LICENSE.llm-mini-bench). Only the prompt, public tools and answer schema go on wire.
package quality

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"math/big"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf16"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

const Bank = "assessment-2.0/536940c"
const instructions = "Submit your final answer by calling the submit_answer tool with the answer object as its arguments. Text replies are not graded. Only your last submit_answer call counts. After submitting, end your turn."

//go:embed assessment-2.0.questions.json
var cards []byte

type object = map[string]any
type task struct {
	ID, Domain, Prompt string
	Tools              []object
	Schema             object `json:"answer_schema"`
	Grading            struct {
		Name     string
		Expected object
		Config   config
	}
}

var bank = func() []task {
	var tasks []task
	if err := json.Unmarshal(cards, &tasks); err != nil {
		panic(err)
	}
	return tasks
}()

func (t task) quick() bool {
	switch t.ID {
	case "R25_Shifted_Pinyin_Abduction", "C25_FourSlot_Readback", "C25_Clock_Belady_Anomaly", "I25_SOP_MinStep_Protocol":
		return true
	}
	return false
}

func (t task) tools() []object {
	return append(t.Tools[:len(t.Tools):len(t.Tools)], object{"type": "function", "name": "submit_answer", "parameters": t.Schema,
		"description": "Submit your final answer. Pass each answer field as a separate argument with the value type shown; do not wrap the answer in a string. Only the last submission is graded."})
}

// Reject duplicate keys, ambiguous roots and overly deep tool input.
func arguments(raw string) object {
	b := []byte(raw)
	if len(b) > 300000 || !json.Valid(b) {
		return nil
	}
	units := 0
	for _, r := range raw {
		units += utf16.RuneLen(r)
	}
	if units > 100000 {
		return nil
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var parse func(int) (any, bool)
	parse = func(depth int) (any, bool) {
		if depth > 20 {
			return nil, false
		}
		v, err := d.Token()
		if err != nil {
			return nil, false
		}
		// The submission passes through JSON.stringify in the JS runner.
		if n, ok := v.(json.Number); ok {
			f, err := n.Float64()
			if err != nil {
				return nil, false
			}
			b, _ := json.Marshal(f)
			return json.Number(b), true
		}
		switch v {
		case json.Delim('{'):
			m := object{}
			for d.More() {
				k, _ := d.Token()
				key := k.(string)
				if _, exists := m[key]; exists {
					return nil, false
				}
				field, ok := parse(depth + 1)
				if !ok {
					return nil, false
				}
				m[key] = field
			}
			d.Token()
			return m, true
		case json.Delim('['):
			list := []any{}
			for d.More() {
				item, ok := parse(depth + 1)
				if !ok {
					return nil, false
				}
				list = append(list, item)
			}
			d.Token()
			return list, true
		}
		return v, true
	}
	v, _ := parse(0)
	m, _ := v.(object)
	return m
}

var separators = regexp.MustCompile(`[ _-]+`)

func normalize(s string) string {
	s = strings.Map(func(r rune) rune {
		if norm.NFKD.PropertiesString(string(r)).CCC() != 0 {
			return -1
		}
		if unicode.IsSpace(r) || r >= 28 && r <= 31 {
			return ' '
		}
		return r
	}, norm.NFKD.String(cases.Fold().String(s)))
	return strings.TrimRight(separators.ReplaceAllString(strings.TrimSpace(s), " "), ".")
}

var decimal = regexp.MustCompile(`^[+-]?(?:[0-9]+/[0-9]+|(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,5})?)$`)

func numeric(v any, expected float64) bool {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case json.Number:
		s = x.String()
	default:
		return false
	}
	if len(s) > 1024 {
		return false
	}
	s = strings.Map(func(r rune) rune {
		if r == ' ' {
			return -1
		}
		if r > '9' && unicode.IsDigit(r) {
			zero := r
			for unicode.IsDigit(zero - 1) {
				zero--
			}
			return '0' + (r-zero)%10
		}
		return r
	}, strings.TrimSpace(s))
	for i, r := range s {
		if r == '_' && (i == 0 || i+1 >= len(s) || s[i-1] < '0' || s[i-1] > '9' || s[i+1] < '0' || s[i+1] > '9') {
			return false
		}
	}
	s = strings.ReplaceAll(s, "_", "")
	if !decimal.MatchString(s) {
		return false
	}
	// big.Rat interprets leading zeroes in fractions as octal.
	if a, b, ok := strings.Cut(s, "/"); ok {
		num, _ := new(big.Int).SetString(a, 10)
		den, _ := new(big.Int).SetString(b, 10)
		return den.Sign() != 0 && num.Cmp(den.Mul(den, big.NewInt(int64(expected)))) == 0
	}
	n, ok := new(big.Rat).SetString(s)
	return ok && n.Cmp(new(big.Rat).SetFloat64(expected)) == 0
}
func matches(v, expected any) bool {
	switch e := expected.(type) {
	case object:
		s, ok := v.(string)
		if !ok {
			return false
		}
		aliases, _ := e["$aliases"].([]any)
		for _, alias := range aliases {
			if normalize(s) == normalize(alias.(string)) {
				return true
			}
		}
		return false
	case []any:
		a, ok := v.([]any)
		if !ok || len(a) != len(e) {
			return false
		}
		for i, k := range e {
			if !matches(a[i], k) {
				return false
			}
		}
		return true
	case float64:
		return numeric(v, e)
	default:
		return v == e
	}
}
