package agybridge

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// TokenFilePath names the legacy slot. Since agy 1.5.30 the marker, not
// modification time, specifies which of two independent sign-ins is active.
func TokenFilePath(home string) string {
	return filepath.Join(home, ".gemini", "antigravity-cli", "antigravity-oauth-token")
}

func tokenFiles(home string) ([2]string, error) {
	path := TokenFilePath(home)
	files := [2]string{path, path + "-unified"}
	if _, err := os.Stat(path + "-unified-session"); err == nil {
		files[0], files[1] = files[1], files[0]
	} else if !errors.Is(err, os.ErrNotExist) {
		return files, err
	}
	return files, nil
}

func readToken(home string) ([]byte, error) {
	files, err := tokenFiles(home)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(files[0])
	if errors.Is(err, os.ErrNotExist) {
		return os.ReadFile(files[1])
	}
	return b, err
}

func CredentialsRecentlyUpdated(home string, window time.Duration) bool {
	files, err := tokenFiles(home)
	if err != nil {
		return false
	}
	if stat, err := os.Stat(TokenFilePath(home) + "-unified-session"); err == nil && time.Since(stat.ModTime()) <= window {
		return true
	}
	for _, path := range files {
		stat, err := os.Stat(path)
		if !errors.Is(err, os.ErrNotExist) {
			return err == nil && time.Since(stat.ModTime()) <= window
		}
	}
	return false
}

func ClearCredentials(home string) error {
	path := TokenFilePath(home)
	var errs []error
	for _, file := range []string{path, path + "-unified", path + "-unified-session", sessionIndexPath(home)} {
		if err := os.Remove(file); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type storedCredential struct {
	Unified      bool   `json:"unified"`
	IDTokenEmail string `json:"id_token_email"`
	IDToken      string `json:"id_token"`
	Email        string `json:"email"`
	UserEmail    string `json:"user_email"`
	Token        *struct {
		RefreshToken string `json:"refresh_token"`
		Expiry       string `json:"expiry"`
	} `json:"token"`
}

func parseCredential(raw []byte) (storedCredential, error) {
	var cred storedCredential
	text := strings.TrimSpace(string(raw))
	var err error
	if data, ok := strings.CutPrefix(text, "go-keyring-base64:"); ok {
		raw, err = base64.RawStdEncoding.DecodeString(strings.TrimRight(data, "="))
	} else if data, ok := strings.CutPrefix(text, "go-keyring-encoded:"); ok {
		raw, err = hex.DecodeString(data)
	}
	if err != nil {
		return cred, err
	}
	err = json.Unmarshal(raw, &cred)
	return cred, err
}

// ExtractEmailFromHome only reads local display metadata. JWT claims aren't
// authentication evidence and must never be used to authorize requests.
func ExtractEmailFromHome(home string) string {
	if home == "" {
		return ""
	}
	raw, err := readToken(home)
	if err != nil {
		return ""
	}
	return CredentialEmail(raw)
}

func CredentialEmail(raw []byte) string {
	cred, err := parseCredential(raw)
	if err != nil {
		return ""
	}
	var claims struct {
		Email string `json:"email"`
	}
	if parts := strings.Split(cred.IDToken, "."); len(parts) >= 2 {
		if b, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "=")); err == nil {
			if json.Unmarshal(b, &claims) != nil {
				claims.Email = ""
			}
		}
	}
	for _, v := range []string{cred.IDTokenEmail, claims.Email, cred.Email, cred.UserEmail} {
		v = strings.TrimSpace(v)
		if strings.Contains(v, "@") && !strings.ContainsAny(v, "\r\n") {
			r := []rune(v)
			return string(r[:min(len(r), 200)])
		}
	}
	return ""
}

func writePrivateFile(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".apiary-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func ImportOAuthToken(home string, raw []byte) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return errors.New("empty oauth token")
	}
	path := TokenFilePath(home)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	// Session routes can only survive a refresh of the same identity.
	if email := CredentialEmail(raw); email == "" || !strings.EqualFold(email, ExtractEmailFromHome(home)) {
		if err := os.Remove(sessionIndexPath(home)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	// Keep opaque legacy imports compatible, including keyring wrapping.
	// Remove the opposite credential slot so a Hive never falls back to a stale identity.
	cred, err := parseCredential(raw)
	marker := path + "-unified-session"
	if err == nil && cred.Unified {
		if err := writePrivateFile(path+"-unified", raw); err != nil {
			return err
		}
		if err := writePrivateFile(marker, nil); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	} else {
		if err := writePrivateFile(path, raw); err != nil {
			return err
		}
		for _, stale := range []string{marker, path + "-unified"} {
			if err := os.Remove(stale); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	return SettleHome(home)
}

// Neither slot present means signed out. An unreadable slot is not evidence
// of logout and must not silently select a different sign-in.
func signedOut(home string) bool {
	file := TokenFilePath(home)
	for _, name := range []string{file, file + "-unified"} {
		if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
			return false
		}
	}
	return true
}

// Login writes into a temporary home. Promote only the selected slot after
// duplicate-account checks, preserving the existing sign-in on failure.
func (s *LoginSession) Credential() ([]byte, error) { return readToken(s.homeDir) }
