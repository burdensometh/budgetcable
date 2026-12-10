package plan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

const (
	Version          = 1
	MaxSegments      = 2048
	MaxIndexPage     = 200
	MaxManifestBytes = 1 << 20
	MaxArtifactBytes = int64(1 << 40)
)

var (
	ErrInvalid  = errors.New("invalid plan or object")
	ErrNotFound = errors.New("record not found")
	ErrConflict = errors.New("identity conflict")
	ErrSize     = errors.New("size rejected")
	ErrCorrupt  = errors.New("stored record is inconsistent")
)

type Segment struct {
	Object string `json:"object"`
	Offset int64  `json:"offset"`
	Length int64  `json:"length"`
}

type Draft struct {
	Name      string    `json:"name"`
	MediaType string    `json:"media_type,omitempty"`
	Segments  []Segment `json:"segments"`
}

type Manifest struct {
	Version     int       `json:"version"`
	Tenant      string    `json:"tenant"`
	Name        string    `json:"name"`
	MediaType   string    `json:"media_type"`
	Segments    []Segment `json:"segments"`
	Size        int64     `json:"size"`
	Identity    string    `json:"identity"`
	PublishedAt time.Time `json:"published_at"`
}

type Summary struct {
	Name        string    `json:"name"`
	Size        int64     `json:"size"`
	MediaType   string    `json:"media_type"`
	Identity    string    `json:"identity"`
	PublishedAt time.Time `json:"published_at"`
}

// Tombstone records the most recent removal of a plan name. HTTP date
// validators only carry one-second resolution, so a replacement published in
// the same wall-clock second as a removed version must be stamped strictly
// later to remain distinguishable from the bytes it replaced.
type Tombstone struct {
	Tenant      string    `json:"tenant"`
	Name        string    `json:"name"`
	Identity    string    `json:"identity"`
	PublishedAt time.Time `json:"published_at"`
	RemovedAt   time.Time `json:"removed_at"`
}

func (m Manifest) Summary() Summary {
	return Summary{m.Name, m.Size, m.MediaType, m.Identity, m.PublishedAt}
}

func (m Manifest) ETag() string {
	return "\"" + m.Identity + "\""
}

type Object struct {
	Digest  string `json:"digest"`
	Size    int64  `json:"size"`
	Created bool   `json:"created,omitempty"`
}

type Page struct {
	Items []Summary `json:"items"`
	Next  string    `json:"next,omitempty"`
}

func ValidName(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			continue
		}
		if i > 0 && (c == '-' || c == '_') {
			continue
		}
		return false
	}
	return true
}

func ValidDigest(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func mediaType(s string) (string, error) {
	switch s {
	case "", "application/octet-stream":
		return "application/octet-stream", nil
	case "application/x-tar", "application/pdf", "text/plain", "text/csv", "application/json":
		return s, nil
	default:
		return "", fmt.Errorf("%w: unsupported media type", ErrInvalid)
	}
}

func checkSegments(parts []Segment) (int64, error) {
	if len(parts) == 0 || len(parts) > MaxSegments {
		return 0, fmt.Errorf("%w: provide between 1 and %d segments", ErrInvalid, MaxSegments)
	}
	var total int64
	for i, part := range parts {
		if !ValidDigest(part.Object) || part.Offset < 0 || part.Length <= 0 ||
			part.Offset > math.MaxInt64-part.Length {
			return 0, fmt.Errorf("%w: segment %d", ErrInvalid, i)
		}
		if part.Length > MaxArtifactBytes-total {
			return 0, fmt.Errorf("%w: logical artifact size", ErrSize)
		}
		total += part.Length
	}
	return total, nil
}

func newManifest(tenant string, d Draft, now time.Time) (Manifest, error) {
	if !ValidName(tenant) || !ValidName(d.Name) {
		return Manifest{}, fmt.Errorf("%w: invalid tenant or plan name", ErrInvalid)
	}
	kind, err := mediaType(d.MediaType)
	if err != nil {
		return Manifest{}, err
	}
	n, err := checkSegments(d.Segments)
	if err != nil {
		return Manifest{}, err
	}
	m := Manifest{
		Version:     Version,
		Tenant:      tenant,
		Name:        d.Name,
		MediaType:   kind,
		Segments:    append([]Segment(nil), d.Segments...),
		Size:        n,
		PublishedAt: now.UTC(),
	}
	m.Identity, err = identity(m)
	return m, err
}

func identity(m Manifest) (string, error) {
	key := struct {
		Version   int       `json:"version"`
		Tenant    string    `json:"tenant"`
		Name      string    `json:"name"`
		MediaType string    `json:"media_type"`
		Segments  []Segment `json:"segments"`
	}{m.Version, m.Tenant, m.Name, m.MediaType, m.Segments}
	b, err := json.Marshal(key)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func validateManifest(m Manifest, tenant, name string) error {
	if m.Version != Version || m.Tenant != tenant || m.Name != name ||
		m.PublishedAt.IsZero() || !ValidDigest(m.Identity) {
		return fmt.Errorf("%w: plan header", ErrCorrupt)
	}
	kind, err := mediaType(m.MediaType)
	if err != nil || kind != m.MediaType {
		return fmt.Errorf("%w: media type", ErrCorrupt)
	}
	size, err := checkSegments(m.Segments)
	if err != nil || size != m.Size {
		return fmt.Errorf("%w: segment length", ErrCorrupt)
	}
	hash, err := identity(m)
	if err != nil || hash != m.Identity {
		return fmt.Errorf("%w: manifest hash", ErrCorrupt)
	}
	return nil
}
