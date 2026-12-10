package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"time"
)

const (
	KiB         = 1 << 10
	MiB         = 1 << 20
	MaxTenants  = 128
	MaxBody     = 128 * KiB
	ByteCeiling = int64(8) << 30
	// MinRate is the smallest selectable aggregate delivery budget. A zero
	// rate means the tenant's exports are not throttled.
	MinRate = int64(64 * KiB)
	MaxRate = int64(1) << 30
)

var (
	ErrInvalid   = errors.New("invalid policy")
	ErrStale     = errors.New("policy generation changed")
	ErrUnknown   = errors.New("unknown policy generation")
	ErrExhausted = errors.New("policy generation exhausted")
)

type Limits struct {
	Sessions int   `json:"sessions"`
	Bytes    int64 `json:"bytes"`
	Queued   int   `json:"queued"`
}

type Tenant struct {
	Limits
	// RateBytesPerSec caps the combined delivery rate of all of the tenant's
	// active export connections. Zero disables the delivery budget.
	RateBytesPerSec int64 `json:"rate_bytes_per_sec,omitempty"`
	Paused          bool  `json:"paused,omitempty"`
}

type Transfer struct {
	ChunkBytes     int `json:"chunk_bytes"`
	WindowChunks   int `json:"window_chunks"`
	FlushBytes     int `json:"flush_bytes"`
	WriteTimeoutMS int `json:"write_timeout_ms"`
}

func (t Transfer) WindowBytes() int64 {
	return int64(t.ChunkBytes) * int64(t.WindowChunks)
}

func (t Transfer) WriteTimeout() time.Duration {
	return time.Duration(t.WriteTimeoutMS) * time.Millisecond
}

type Config struct {
	Global        Limits            `json:"global"`
	DefaultTenant Tenant            `json:"default_tenant"`
	Tenants       map[string]Tenant `json:"tenants,omitempty"`
	Transfer      Transfer          `json:"transfer"`
	WaitTimeoutMS int               `json:"wait_timeout_ms"`
}

func Default() Config {
	return Config{
		Global:        Limits{Sessions: 24, Bytes: 192 * MiB, Queued: 96},
		DefaultTenant: Tenant{Limits: Limits{Sessions: 8, Bytes: 128 * MiB, Queued: 24}},
		Transfer:      Transfer{ChunkBytes: 512 * KiB, WindowChunks: 32, FlushBytes: 256 * KiB, WriteTimeoutMS: 30000},
		WaitTimeoutMS: 750,
	}
}

func (c Config) Clone() Config {
	c.Tenants = maps.Clone(c.Tenants)
	return c
}

func (c Config) WaitTimeout() time.Duration {
	return time.Duration(c.WaitTimeoutMS) * time.Millisecond
}

func (c Config) ForTenant(name string) Tenant {
	if limit, ok := c.Tenants[name]; ok {
		return limit
	}
	return c.DefaultTenant
}

func validName(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		switch {
		case b >= 'a' && b <= 'z', b >= '0' && b <= '9':
		case i > 0 && (b == '-' || b == '_'):
		default:
			return false
		}
	}
	return true
}

func limits(label string, l Limits) error {
	if l.Sessions < 1 || l.Sessions > 4096 {
		return fmt.Errorf("%w: %s sessions out of range", ErrInvalid, label)
	}
	if l.Bytes < 4*KiB || l.Bytes > ByteCeiling {
		return fmt.Errorf("%w: %s byte budget out of range", ErrInvalid, label)
	}
	if l.Queued < 0 || l.Queued > 4096 {
		return fmt.Errorf("%w: %s queue out of range", ErrInvalid, label)
	}
	return nil
}

func tenantLimits(label string, t Tenant, global Limits, window int64) error {
	if err := limits(label, t.Limits); err != nil {
		return err
	}
	if t.Sessions > global.Sessions || t.Bytes > global.Bytes || t.Queued > global.Queued {
		return fmt.Errorf("%w: %s exceeds global limits", ErrInvalid, label)
	}
	if !t.Paused && t.Bytes < window {
		return fmt.Errorf("%w: %s cannot support one transfer window", ErrInvalid, label)
	}
	if t.RateBytesPerSec != 0 && (t.RateBytesPerSec < MinRate || t.RateBytesPerSec > MaxRate) {
		return fmt.Errorf("%w: %s rate budget out of range", ErrInvalid, label)
	}
	return nil
}

func (c Config) Validate() error {
	if err := limits("global", c.Global); err != nil {
		return err
	}
	t := c.Transfer
	if t.ChunkBytes < 4*KiB || t.ChunkBytes > 2*MiB || t.ChunkBytes%(4*KiB) != 0 {
		return fmt.Errorf("%w: chunk_bytes must be 4 KiB aligned, between 4 KiB and 2 MiB", ErrInvalid)
	}
	if t.WindowChunks < 1 || t.WindowChunks > 128 || t.WindowBytes() > c.Global.Bytes {
		return fmt.Errorf("%w: invalid transfer window for global budget", ErrInvalid)
	}
	if t.FlushBytes < 1 || t.FlushBytes > 16*MiB {
		return fmt.Errorf("%w: invalid flush threshold", ErrInvalid)
	}
	if t.WriteTimeoutMS < 50 || t.WriteTimeoutMS > 120000 || c.WaitTimeoutMS < 5 || c.WaitTimeoutMS > 30000 {
		return fmt.Errorf("%w: timeout out of range", ErrInvalid)
	}
	if len(c.Tenants) > MaxTenants {
		return fmt.Errorf("%w: too many overrides", ErrInvalid)
	}
	if err := tenantLimits("default_tenant", c.DefaultTenant, c.Global, t.WindowBytes()); err != nil {
		return err
	}
	for name, limit := range c.Tenants {
		if !validName(name) {
			return fmt.Errorf("%w: bad tenant name", ErrInvalid)
		}
		if err := tenantLimits(name, limit, c.Global, t.WindowBytes()); err != nil {
			return err
		}
	}
	return nil
}

func Decode(r io.Reader) (Config, error) {
	var c Config
	raw, err := io.ReadAll(io.LimitReader(r, MaxBody+1))
	if err != nil {
		return c, err
	}
	if len(raw) > MaxBody {
		return c, fmt.Errorf("%w: policy too large", ErrInvalid)
	}
	if err := decodeStrict(raw, &c); err != nil {
		return c, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func ReadFile(name string) (Config, error) {
	f, err := os.Open(name)
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	return Decode(f)
}

func fingerprint(c Config) (string, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(b)
	return hex.EncodeToString(hash[:]), nil
}
