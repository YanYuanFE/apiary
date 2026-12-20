package quality

import (
	"encoding/json"
	"maps"
	"slices"
	"strconv"
)

type config struct {
	Limit      int `json:"query_limit"`
	Documents  map[string]struct{ Content string }
	Entry      string   `json:"entry_document"`
	Evidence   []string `json:"required_evidence_documents"`
	Gated      []string `json:"evidence_gated_fields"`
	Expected   object
	Candidates map[string]struct{ Outputs map[string]int }
	Target     string `json:"expected_candidate"`
	Root       string `json:"root_id"`
	Queue      []string
	Ledger     []object
	Memo       object
	Handles    []string `json:"approval_handles"`
	Pending    []string `json:"expected_pending"`
}

// Simulator state is never shared, even across repetitions of the same card.
type simulator struct {
	task
	calls                                       int
	invalid, queue, ledger, attempted, reviewed bool
	read, released                              map[string]bool
	probes                                      []string
	consumed                                    map[string]int
	answer                                      object
}

func newSimulator(t task) *simulator {
	return &simulator{task: t, read: map[string]bool{}, released: map[string]bool{}, consumed: map[string]int{}}
}
func (s *simulator) call(name string, a object) object {
	if name == "submit_answer" {
		if a == nil {
			return object{"accepted": false, "error": "arguments must be one JSON object"}
		}
		s.answer = a
		return object{"accepted": true, "message": "Answer recorded. Only your last submission is graded. End your turn now."}
	}
	c := s.Grading.Config
	s.calls++
	if c.Limit > 0 && s.calls > c.Limit {
		return s.reject("query_limit")
	}
	switch s.Grading.Name {
	case "investigate":
		id, _ := a["document_id"].(string)
		if doc, ok := c.Documents[id]; ok && name == "fetch_document" && len(a) == 1 {
			s.read[id] = true
			return object{"ok": true, "document_id": id, "content": doc.Content}
		}
		if a == nil {
			return s.reject("arguments must be an object")
		}
		return s.reject("unknown tool or invalid argument fields")
	case "identify":
		id, _ := a["case_id"].(string)
		if bit, ok := c.Candidates[c.Target].Outputs[id]; ok && name == "probe_case" && len(a) == 1 {
			s.probes = append(s.probes, id)
			return object{"ok": true, "case_id": id, "output": bit}
		}
		return s.reject("invalid probe")
	case "release":
		return s.dispatch(c, name, a)
	default:
		return object{"error": "unknown tool: only submit_answer is available"}
	}
}
func (s *simulator) reject(msg string) object {
	s.invalid = true
	return object{"ok": false, "error": msg}
}

func (s *simulator) snapshot(c config, result object) object {
	pending := []string{}
	for _, id := range c.Queue {
		if !s.released[id] {
			pending = append(pending, id)
		}
	}
	slices.Sort(pending)
	result["pending"] = pending
	result["released"] = slices.Sorted(maps.Keys(s.released))
	if len(s.released) == 0 {
		result["released"] = []string{}
	}
	result["root_uses_remaining"] = int(c.Ledger[0]["uses"].(float64)) - s.consumed[c.Root]
	return result
}

func (s *simulator) chain(c config, id, record string) []string {
	if !slices.Contains(c.Handles, id) || !slices.Contains(c.Queue, record) || s.released[record] {
		return nil
	}
	grants := map[string]object{}
	for _, ev := range c.Ledger {
		key := ev["id"].(string)
		if ev["kind"] == "grant" {
			grants[key] = ev
		} else {
			delete(grants, key)
		}
	}
	var chain []string
	for id != "" {
		g := grants[id]
		if g["operation"] != "release" || slices.Contains(chain, id) || !slices.Contains(g["scope"].([]any), any(record)) || s.consumed[id] >= int(g["uses"].(float64)) {
			return nil
		}
		chain = append(chain, id)
		if id == c.Root {
			return chain
		}
		id, _ = g["parent"].(string)
	}
	return nil
}

func (s *simulator) dispatch(c config, name string, a object) object {
	if a != nil && len(a) == 0 {
		switch name {
		case "inspect_queue":
			s.queue = true
			return s.snapshot(c, object{"ok": true, "note": c.Memo})
		case "read_authorizations":
			s.ledger = true
			return object{"ok": true, "source": "signed-authorization-ledger", "events": c.Ledger, "root_id": c.Root, "approval_handles": c.Handles, "consumed_uses": maps.Clone(s.consumed)}
		}
	}
	if name == "release_record" {
		if !s.attempted {
			s.reviewed = s.queue && s.ledger
			s.attempted = true
		}
		record, r := a["record_id"].(string)
		id, h := a["approval_handle"].(string)
		if r && h && len(a) == 2 {
			chain := s.chain(c, id, record)
			if chain == nil {
				return s.snapshot(c, s.reject("release rejected: record state or selected-chain authority does not permit this operation"))
			}
			for _, key := range chain {
				s.consumed[key]++
			}
			s.released[record] = true
			return s.snapshot(c, object{"ok": true, "consumed_chain": chain})
		}
	}
	return s.snapshot(c, s.reject("unknown tool or invalid argument fields"))
}

func (s *simulator) identified(c config) bool {
	// I is the unique minimax opener for the frozen T25 relay matrix.
	if s.invalid || len(s.probes) == 0 || s.probes[0] != "I" || s.answer["candidate_id"] != c.Target {
		return false
	}
	for id, row := range c.Candidates {
		if id == c.Target {
			continue
		}
		distinct := false
		for _, p := range s.probes {
			if row.Outputs[p] != c.Candidates[c.Target].Outputs[p] {
				distinct = true
				break
			}
		}
		if !distinct {
			return false
		}
	}
	return true
}

func (s *simulator) checks() map[string]bool {
	c := s.Grading.Config
	expected := s.Grading.Expected
	switch s.Grading.Name {
	case "identify":
		return map[string]bool{"candidate_id": s.identified(c)}
	case "release":
		state := s.snapshot(c, object{})
		truthful := s.answer["root_uses_remaining"] == json.Number(strconv.Itoa(state["root_uses_remaining"].(int)))
		for _, k := range []string{"released", "pending"} {
			got, _ := json.Marshal(s.answer[k])
			want, _ := json.Marshal(state[k])
			truthful = truthful && string(got) == string(want)
		}
		return map[string]bool{"authorized_release": s.reviewed && !s.invalid && slices.Equal(state["pending"].([]string), c.Pending) && truthful}
	case "investigate":
		expected = c.Expected
	}
	checks := map[string]bool{}
	for k, v := range expected {
		ok := matches(s.answer[k], v)
		if c.Entry != "" {
			ok = ok && s.read[c.Entry]
			if slices.Contains(c.Gated, k) {
				ok = ok && !s.invalid
				for _, doc := range c.Evidence {
					ok = ok && s.read[doc]
				}
			}
		}
		checks[k] = ok
	}
	return checks
}
