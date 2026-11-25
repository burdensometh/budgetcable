package service

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"budgetcable/internal/plan"
)

const maxCredentialsSize = 128 << 10

type Credentials struct {
	Admin   string            `json:"admin"`
	Tenants map[string]string `json:"tenants"`
}

func DemoCredentials() Credentials {
	return Credentials{
		Admin: "budgetcable-demo-admin",
		Tenants: map[string]string{
			"alpha": "budgetcable-demo-alpha",
			"bravo": "budgetcable-demo-bravo",
			"fast":  "budgetcable-demo-fast",
		},
	}
}

func (c Credentials) clone() Credentials {
	copy := Credentials{Admin: c.Admin, Tenants: make(map[string]string, len(c.Tenants))}
	for name, token := range c.Tenants {
		copy.Tenants[name] = token
	}
	return copy
}

func tokenValid(token string) bool {
	if len(token) < 16 || len(token) > 256 {
		return false
	}
	return strings.IndexFunc(token, func(c rune) bool { return c < 33 || c > 126 }) < 0
}

func (c Credentials) Validate() error {
	if !tokenValid(c.Admin) || len(c.Tenants) == 0 || len(c.Tenants) > 512 {
		return errors.New("admin token and 1–512 tenant tokens are required")
	}
	seen := map[string]bool{c.Admin: true}
	for name, token := range c.Tenants {
		if !plan.ValidName(name) || !tokenValid(token) {
			return fmt.Errorf("invalid tenant credentials for %q", name)
		}
		if seen[token] {
			return errors.New("tokens must be distinct")
		}
		seen[token] = true
	}
	return nil
}

func secureEqual(configured, presented string) bool {
	expected := sha256.Sum256([]byte(configured))
	given := sha256.Sum256([]byte(presented))
	same := subtle.ConstantTimeCompare(expected[:], given[:]) == 1
	return configured != "" && presented != "" && same
}

func (c Credentials) authorizeTenant(tenant, token string) bool {
	return secureEqual(c.Tenants[tenant], token)
}

func ReadCredentials(path string) (Credentials, error) {
	cfg := Credentials{}
	f, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return cfg, err
	}
	if !st.Mode().IsRegular() || st.Size() > maxCredentialsSize {
		return cfg, errors.New("credentials must be a bounded regular JSON file")
	}
	dec := json.NewDecoder(io.LimitReader(f, maxCredentialsSize+1))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return Credentials{}, fmt.Errorf("decode credentials: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Credentials{}, errors.New("credentials must be one JSON object")
	}
	return cfg, cfg.Validate()
}
