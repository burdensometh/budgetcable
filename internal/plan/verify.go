package plan

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"time"
)

type CheckState string

const (
	Healthy       CheckState = "healthy"
	MissingObject CheckState = "missing_object"
	WrongSize     CheckState = "wrong_size"
	WrongDigest   CheckState = "wrong_digest"
	ReadFailure   CheckState = "read_failure"
	Unchecked     CheckState = "unchecked"
)

type VerifyOptions struct {
	Digest      bool
	ByteBudget  int64
	ObjectLimit int
}

type ObjectCheck struct {
	Digest        string     `json:"digest"`
	RequiredBytes int64      `json:"required_bytes"`
	ActualBytes   int64      `json:"actual_bytes"`
	Segments      int        `json:"segments"`
	CheckedBytes  int64      `json:"checked_bytes"`
	State         CheckState `json:"state"`
	Computed      string     `json:"computed_digest,omitempty"`
}

type Verification struct {
	Tenant         string        `json:"tenant"`
	Plan           string        `json:"plan"`
	Identity       string        `json:"identity"`
	Started        time.Time     `json:"started"`
	Finished       time.Time     `json:"finished"`
	LogicalBytes   int64         `json:"logical_bytes"`
	UniqueObjects  int           `json:"unique_objects"`
	CheckedObjects int           `json:"checked_objects"`
	CheckedBytes   int64         `json:"checked_bytes"`
	Results        []ObjectCheck `json:"results"`
	DigestMode     bool          `json:"digest_mode"`
	Healthy        bool          `json:"healthy"`
	Complete       bool          `json:"complete"`
}

func collectRequirements(m Manifest) []ObjectCheck {
	indexes := make(map[string]int)
	objects := make([]ObjectCheck, 0, min(128, len(m.Segments)))
	for _, part := range m.Segments {
		idx, ok := indexes[part.Object]
		if !ok {
			idx = len(objects)
			indexes[part.Object] = idx
			objects = append(objects, ObjectCheck{Digest: part.Object, State: Unchecked})
		}
		target := &objects[idx]
		target.RequiredBytes = max(target.RequiredBytes, part.Offset+part.Length)
		target.Segments++
	}
	return objects
}

func (s *Store) Verify(ctx context.Context, tenant, name, guard string, opts VerifyOptions) (Verification, error) {
	if opts.ObjectLimit < 1 || opts.ObjectLimit > MaxSegments || opts.ByteBudget < 0 ||
		opts.ByteBudget > MaxArtifactBytes {
		return Verification{}, ErrInvalid
	}
	start := s.now().UTC()
	m, err := s.Get(tenant, name)
	if err != nil {
		return Verification{}, err
	}
	if guard != "" && guard != m.ETag() {
		return Verification{}, ErrConflict
	}
	objects := collectRequirements(m)
	limit := min(len(objects), opts.ObjectLimit)
	report := Verification{
		Tenant: tenant, Plan: name, Identity: m.Identity, Started: start, LogicalBytes: m.Size,
		UniqueObjects: len(objects), Results: objects[:limit],
		DigestMode: opts.Digest, Healthy: true, Complete: len(objects) == limit,
	}
	var buf []byte
	if opts.Digest {
		buf = make([]byte, maxUploadBuffer)
	}
	for i := range report.Results {
		if err := ctx.Err(); err != nil {
			return Verification{}, err
		}
		obj := &report.Results[i]
		if err := s.verifyObject(ctx, tenant, obj, opts.Digest, opts.ByteBudget-report.CheckedBytes, buf); err != nil {
			return Verification{}, err
		}
		report.CheckedBytes += obj.CheckedBytes
		switch obj.State {
		case Unchecked:
			report.Complete = false
		case Healthy:
			report.CheckedObjects++
		default:
			report.Healthy = false
			report.CheckedObjects++
		}
	}
	report.Finished = s.now().UTC()
	return report, nil
}

func (s *Store) verifyObject(ctx context.Context, tenant string, item *ObjectCheck, digest bool,
	budget int64, buf []byte) error {
	if !digest {
		obj, err := s.StatObject(tenant, item.Digest)
		if err != nil {
			item.State = verifyError(err)
		} else if obj.Size < item.RequiredBytes {
			item.State = WrongSize
		} else {
			item.State = Healthy
		}
		item.ActualBytes = obj.Size
		return nil
	}
	f, size, err := s.OpenObject(tenant, item.Digest)
	if err != nil {
		item.State = verifyError(err)
		return nil
	}
	defer f.Close()
	item.ActualBytes = size
	if size < item.RequiredBytes {
		item.State = WrongSize
		return nil
	}
	if size > budget {
		return nil
	}
	hash := sha256.New()
	n, err := io.CopyBuffer(hash, io.LimitReader(contextReader{ctx, f}, size), buf)
	item.CheckedBytes = n
	if err := ctx.Err(); err != nil {
		return err
	}
	if err != nil || n != size {
		item.State = ReadFailure
		return nil
	}
	stat, err := f.Stat()
	if err != nil || stat.Size() != size {
		item.State = ReadFailure
		return nil
	}
	item.Computed = hex.EncodeToString(hash.Sum(nil))
	if item.Digest != item.Computed {
		item.State = WrongDigest
		return nil
	}
	item.State = Healthy
	return nil
}

func verifyError(err error) CheckState {
	if errors.Is(err, ErrNotFound) || os.IsNotExist(err) {
		return MissingObject
	}
	return ReadFailure
}
