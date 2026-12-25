package hive

import "fmt"

// Status represents the lifecycle state of a Hive Account Pod.
type Status string

const (
	StatusProvisioning Status = "PROVISIONING"
	StatusNeedAuth     Status = "NEED_AUTH"
	StatusProbeEgress  Status = "PROBE_EGRESS"
	StatusReady        Status = "READY"
	StatusDraining     Status = "DRAINING"
	StatusSleeping     Status = "SLEEPING"
	StatusPaused       Status = "PAUSED"
	StatusResting      Status = "RESTING"
	StatusCooldown     Status = "COOLDOWN"
	StatusEgressErr    Status = "EGRESS_ERR"
	StatusAuthExpired  Status = "AUTH_EXPIRED"
	StatusBanned       Status = "BANNED"
)

var allowedTransitions = map[Status]map[Status]bool{
	StatusProvisioning: {StatusNeedAuth: true, StatusProbeEgress: true, StatusEgressErr: true},
	StatusNeedAuth:     {StatusProbeEgress: true, StatusBanned: true},
	StatusProbeEgress:  {StatusReady: true, StatusEgressErr: true, StatusAuthExpired: true, StatusPaused: true, StatusBanned: true},
	StatusReady:        {StatusDraining: true, StatusResting: true, StatusCooldown: true, StatusEgressErr: true, StatusAuthExpired: true, StatusBanned: true, StatusPaused: true},
	StatusDraining:     {StatusSleeping: true, StatusPaused: true, StatusNeedAuth: true, StatusProvisioning: true, StatusReady: true},
	StatusSleeping:     {StatusProbeEgress: true, StatusReady: true, StatusPaused: true, StatusProvisioning: true},
	StatusPaused:       {StatusProbeEgress: true, StatusReady: true, StatusNeedAuth: true, StatusProvisioning: true},
	StatusResting:      {StatusReady: true, StatusCooldown: true, StatusEgressErr: true, StatusAuthExpired: true, StatusDraining: true, StatusPaused: true},
	StatusCooldown:     {StatusReady: true, StatusProbeEgress: true, StatusDraining: true, StatusAuthExpired: true, StatusBanned: true, StatusPaused: true},
	StatusEgressErr:    {StatusProbeEgress: true, StatusPaused: true, StatusProvisioning: true},
	StatusAuthExpired:  {StatusNeedAuth: true, StatusProbeEgress: true, StatusPaused: true, StatusBanned: true},
}

// CanTransition reports whether moving a Hive Pod from -> to is valid.
func CanTransition(from, to Status) bool {
	if from == to {
		return true
	}
	next, ok := allowedTransitions[from]
	return ok && next[to]
}

// ValidateTransition returns an error when from -> to violates the state machine.
func ValidateTransition(from, to Status) error {
	if !CanTransition(from, to) {
		return fmt.Errorf("invalid hive state transition: %s -> %s", from, to)
	}
	return nil
}
