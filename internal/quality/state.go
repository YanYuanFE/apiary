package quality

import "time"

const (
	Unknown    = "unknown"
	Healthy    = "healthy"
	Suspect    = "suspect"
	Degraded   = "degraded"
	Recovering = "recovering"
)

type Observation struct {
	Requested string    `json:"requested"`
	Actual    string    `json:"actual"`
	Source    string    `json:"source"`
	Mismatch  bool      `json:"mismatch"`
	At        time.Time `json:"at"`
}

type State struct {
	Latest      int64      `json:"latest"`
	Status      string     `json:"status"`
	Score       *float64   `json:"score,omitempty"`
	LastProfile *Profile   `json:"last_profile,omitempty"`
	Checked     *time.Time `json:"checked,omitempty"`
	Attempt     *time.Time `json:"attempt,omitempty"`
	Error       string     `json:"error,omitempty"`
	// Confirmation is scoped to a calibration. The resulting hold is account-wide.
	ReviewProfile *Profile `json:"review_profile,omitempty"`
	Confirmation  *Profile `json:"confirmation,omitempty"`
	Calibration   int64    `json:"calibration,omitempty"`
	Low           int      `json:"low"`
	Pass          int      `json:"pass"`
}

func (s State) Held() bool { return s.Status == Degraded || s.Status == Recovering }

type Summary struct {
	State
	Observed   int          `json:"observed"`
	Mismatches int          `json:"mismatches"`
	Last       *Observation `json:"last,omitempty"`
	Mismatch   *Observation `json:"mismatch,omitempty"`
}
type Baseline struct {
	Profile
	ID      int64   `json:"id"`
	Score   float64 `json:"score"`
	Account string  `json:"account_id"`
	Group   string  `json:"group_id"`
}

// Both transitions and peer comparisons use the same inclusive boundary.
func (b Baseline) Passing(score float64) bool { return b.Score > 0 && score/b.Score >= 0.85 }
func (b Baseline) Severe(score float64) bool  { return b.Score > 0 && score/b.Score < 0.65 }

func (s *State) Apply(r *Run, b Baseline, control bool) {
	if s.Status == "" {
		s.Status = Unknown
	}
	if r.Mode == "fingerprint" {
		r.Verdict = "auxiliary"
		return
	}
	s.Attempt = &r.Finished
	s.Error = r.Error
	if r.Error != "" || r.Score == nil {
		r.Verdict = "invalid"
		return
	}
	s.Score = r.Score
	s.Checked = &r.Finished
	s.LastProfile = &r.Profile
	if b.Score <= 0 || b.Profile != r.Profile {
		r.Verdict = "uncalibrated"
		return
	}
	r.Baseline = &b.Score
	passing, severe := b.Passing(*r.Score), b.Severe(*r.Score)
	// Do not release an account on a different model or easier/shorter test.
	if s.Held() && (s.Confirmation == nil || *s.Confirmation != r.Profile) {
		r.Verdict = "different_profile"
		return
	}
	if r.Mode != "full" {
		if !passing {
			p := r.Profile
			p.Mode = "full"
			s.ReviewProfile = &p
			s.Status = Suspect
		} else if s.Status != Suspect {
			s.Status = Healthy
		}
		r.Verdict = s.Status
		return
	}
	s.ReviewProfile = &r.Profile
	if s.Calibration != b.ID || s.Confirmation == nil || *s.Confirmation != r.Profile {
		s.Low = 0
		s.Pass = 0
		s.Calibration = b.ID
		s.Confirmation = &r.Profile
	}
	if s.Held() {
		if passing {
			s.Pass++
			s.Status = Recovering
			if s.Pass >= 2 {
				s.Status = Healthy
				s.Low = 0
				s.Pass = 0
			}
		} else {
			s.Pass = 0
			s.Status = Degraded
		}
	} else {
		if !severe {
			s.Low = 0
		}
		switch {
		case passing:
			s.Status = Healthy
		case !severe:
			s.Status = Suspect
		default:
			s.Low++
			s.Status = Suspect
			if s.Low >= 2 {
				if !control {
					r.Verdict = "no_control"
					return
				}
				s.Status = Degraded
			}
		}
	}
	r.Verdict = s.Status
}
