package identity

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net"
	"regexp"
	"strings"
)

// Identity holds the persistent randomized machine identity for one Hive Pod.
type Identity struct {
	Generation    int    `json:"generation"`
	Hostname      string `json:"hostname"`
	ContainerUUID string `json:"container_uuid"`
	GuestMAC      string `json:"guest_mac"`
	GatewayMAC    string `json:"gateway_mac"`
	LinuxUser     string `json:"linux_user"`
	LinuxUID      int    `json:"linux_uid"`
	Timezone      string `json:"tz"`
	Lang          string `json:"lang"`
}

var (
	hostnamePrefixes = []string{
		"DESKTOP", "LAPTOP",
		"LAT5450", "LAT7440", "OPT7020", "XPS9530",
		"T14G4", "T14SG5", "X1CG12", "P16SG3", "M70QG4",
		"EB840G10", "PB450G10", "ZB16G10",
		"B650PRO", "B860MSL", "Z790PG",
	}
	userFirstNames = []string{
		"alex", "ryan", "emma", "liam", "noah", "maya", "owen", "nora",
		"eric", "lucy", "adam", "kate", "mark", "anna", "jack", "zoe",
		"cole", "iris", "luke", "claire", "evan", "sara", "paul", "mila",
	}
	validHostnameRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9-]{0,13}[A-Za-z0-9]$`)
	validUserRe     = regexp.MustCompile(`^[a-z][a-z0-9_]{1,23}$`)
	forbiddenPrefix = []string{"apiary", "cage", "docker", "hive", "claude", "lima"}
)

const alnumUpper = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

func randInt(max int) (int, error) {
	if max <= 0 {
		return 0, errors.New("max must be positive")
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(max)))
	if err != nil {
		return 0, err
	}
	return int(n.Int64()), nil
}

func randSuffix(length int, lower bool) (string, error) {
	b := make([]byte, length)
	for i := range b {
		idx, err := randInt(len(alnumUpper))
		if err != nil {
			return "", err
		}
		b[i] = alnumUpper[idx]
	}
	s := string(b)
	if lower {
		return strings.ToLower(s), nil
	}
	return s, nil
}

func randUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	), nil
}

func randLocalUnicastMAC() (string, error) {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	// Locally administered (bit 1 = 1), unicast (bit 0 = 0).
	b[0] = (b[0] | 0x02) & 0xfe
	return net.HardwareAddr(b[:]).String(), nil
}

// Generate creates a new randomized, realistic Identity for the given generation.
func Generate(generation int, tz, lang string) (*Identity, error) {
	if generation < 1 {
		generation = 1
	}
	if strings.TrimSpace(tz) == "" {
		tz = "America/Los_Angeles"
	}
	if strings.TrimSpace(lang) == "" {
		lang = "en_US.UTF-8"
	}

	pIdx, err := randInt(len(hostnamePrefixes))
	if err != nil {
		return nil, err
	}
	prefix := hostnamePrefixes[pIdx]
	lower := false
	if prefix != "DESKTOP" && prefix != "LAPTOP" {
		coin, err := randInt(2)
		if err != nil {
			return nil, err
		}
		lower = coin == 1
	}
	if lower {
		prefix = strings.ToLower(prefix)
	}
	suffixLen := 15 - len(prefix) - 1
	if suffixLen > 7 {
		suffixLen = 7
	}
	if suffixLen < 5 {
		suffixLen = 5
	}
	suffix, err := randSuffix(suffixLen, lower)
	if err != nil {
		return nil, err
	}
	hostname := prefix + "-" + suffix

	uuid, err := randUUIDv4()
	if err != nil {
		return nil, err
	}
	guestMAC, err := randLocalUnicastMAC()
	if err != nil {
		return nil, err
	}
	gatewayMAC, err := randLocalUnicastMAC()
	if err != nil {
		return nil, err
	}
	for gatewayMAC == guestMAC {
		gatewayMAC, err = randLocalUnicastMAC()
		if err != nil {
			return nil, err
		}
	}

	uIdx, err := randInt(len(userFirstNames))
	if err != nil {
		return nil, err
	}
	uNum, err := randInt(90)
	if err != nil {
		return nil, err
	}
	uidOff, err := randInt(20000)
	if err != nil {
		return nil, err
	}

	id := &Identity{
		Generation:    generation,
		Hostname:      hostname,
		ContainerUUID: uuid,
		GuestMAC:      guestMAC,
		GatewayMAC:    gatewayMAC,
		LinuxUser:     fmt.Sprintf("%s%02d", userFirstNames[uIdx], uNum+10),
		LinuxUID:      10000 + uidOff,
		Timezone:      tz,
		Lang:          lang,
	}
	if err := id.Validate(); err != nil {
		return nil, err
	}
	return id, nil
}

// Validate checks that every required field is well-formed and free of identifying prefixes.
func (id *Identity) Validate() error {
	if id == nil {
		return errors.New("identity is nil")
	}
	if !validHostnameRe.MatchString(id.Hostname) {
		return fmt.Errorf("invalid hostname %q", id.Hostname)
	}
	lowerHost := strings.ToLower(id.Hostname)
	for _, bad := range forbiddenPrefix {
		if strings.HasPrefix(lowerHost, bad) {
			return fmt.Errorf("hostname %q uses forbidden prefix %q", id.Hostname, bad)
		}
	}
	if len(id.ContainerUUID) != 36 {
		return fmt.Errorf("invalid container_uuid %q", id.ContainerUUID)
	}
	gmac, err := net.ParseMAC(id.GuestMAC)
	if err != nil || len(gmac) != 6 || gmac[0]&0x01 != 0 || gmac[0]&0x02 == 0 {
		return fmt.Errorf("invalid guest_mac %q", id.GuestMAC)
	}
	gwmac, err := net.ParseMAC(id.GatewayMAC)
	if err != nil || len(gwmac) != 6 || gwmac[0]&0x01 != 0 || gwmac[0]&0x02 == 0 {
		return fmt.Errorf("invalid gateway_mac %q", id.GatewayMAC)
	}
	if id.GuestMAC == id.GatewayMAC {
		return errors.New("guest_mac and gateway_mac must differ")
	}
	if !validUserRe.MatchString(id.LinuxUser) {
		return fmt.Errorf("invalid linux_user %q", id.LinuxUser)
	}
	if id.LinuxUID < 1000 {
		return fmt.Errorf("linux_uid %d must be non-root (>= 1000)", id.LinuxUID)
	}
	return nil
}
