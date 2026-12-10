package plan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const scanBatch = 128

type TenantStorage struct {
	Tenant         string `json:"tenant"`
	ObjectFiles    int64  `json:"object_files"`
	ObjectBytes    int64  `json:"object_bytes"`
	PlanFiles      int64  `json:"plan_files"`
	PlanBytes      int64  `json:"plan_bytes"`
	UploadFiles    int64  `json:"upload_files"`
	UploadBytes    int64  `json:"upload_bytes"`
	TemporaryFiles int64  `json:"temporary_files"`
	TemporaryBytes int64  `json:"temporary_bytes"`
	Unrecognized   int64  `json:"unrecognized"`
	Vanished       int64  `json:"vanished"`
	Scanned        int    `json:"scanned"`
	Truncated      bool   `json:"truncated"`
}

type Inventory struct {
	At       time.Time       `json:"at"`
	Finished time.Time       `json:"finished"`
	Tenants  []TenantStorage `json:"tenants"`
}

type fileClass int

const (
	unknownFile fileClass = iota
	objectFile
	planFile
	temporaryFile
)

func classify(name string, inObjects bool) fileClass {
	if inObjects && ValidDigest(name) {
		return objectFile
	}
	if !inObjects {
		if label, ok := strings.CutSuffix(name, ".json"); ok && ValidName(label) {
			return planFile
		}
	}
	prefix := ".manifest-"
	if inObjects {
		prefix = ".upload-"
	}
	if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".tmp") {
		return temporaryFile
	}
	return unknownFile
}

func listBatches(ctx context.Context, path string, visit func(os.DirEntry) (bool, error)) error {
	dir, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := dir.ReadDir(scanBatch)
		for _, entry := range entries {
			keep, visitErr := visit(entry)
			if visitErr != nil || !keep {
				return visitErr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (s *Store) Inventory(ctx context.Context, tenants []string, perTenant int) (Inventory, error) {
	start := s.now().UTC()
	if len(tenants) > 512 || perTenant < 1 || perTenant > 100000 {
		return Inventory{}, ErrInvalid
	}
	list := append([]string(nil), tenants...)
	sort.Strings(list)
	report := Inventory{At: start, Tenants: make([]TenantStorage, 0, len(list))}
	for i, tenant := range list {
		if !ValidName(tenant) || i > 0 && tenant == list[i-1] {
			return Inventory{}, ErrInvalid
		}
		row := TenantStorage{Tenant: tenant}
		if err := scanTenant(ctx, s.objectDir(tenant), true, perTenant, &row); err != nil {
			return Inventory{}, err
		}
		if !row.Truncated {
			if err := scanTenant(ctx, s.manifestDir(tenant), false, perTenant, &row); err != nil {
				return Inventory{}, err
			}
		}
		if !row.Truncated {
			if err := scanUploads(ctx, s.uploadDirectory(tenant), perTenant-row.Scanned, &row); err != nil {
				return Inventory{}, err
			}
		}
		report.Tenants = append(report.Tenants, row)
	}
	report.Finished = s.now().UTC()
	return report, nil
}

func scanTenant(ctx context.Context, dir string, objects bool, limit int, out *TenantStorage) error {
	return listBatches(ctx, dir, func(e os.DirEntry) (bool, error) {
		if out.Scanned == limit {
			out.Truncated = true
			return false, nil
		}
		out.Scanned++
		fi, err := e.Info()
		if os.IsNotExist(err) {
			out.Vanished++
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if !fi.Mode().IsRegular() {
			out.Unrecognized++
			return true, nil
		}
		switch classify(e.Name(), objects) {
		case objectFile:
			out.ObjectFiles++
			out.ObjectBytes += fi.Size()
		case planFile:
			out.PlanFiles++
			out.PlanBytes += fi.Size()
		case temporaryFile:
			out.TemporaryFiles++
			out.TemporaryBytes += fi.Size()
		default:
			out.Unrecognized++
		}
		return true, nil
	})
}

type Cleanup struct {
	Tenants int   `json:"tenants"`
	Files   int64 `json:"removed_files"`
	Bytes   int64 `json:"removed_bytes"`
}

// CleanTemporary is run only while the caller holds the exclusive directory
// lock and before accepting uploads. Final object and plan names are untouched.
// Resumable upload staging (uploads/<digest>.part and its state record) is also
// untouched so an interrupted upload can resume after restart; only orphaned
// state-write temp files inside upload directories are removed.
func (s *Store) CleanTemporary(ctx context.Context) (Cleanup, error) {
	var out Cleanup
	err := listBatches(ctx, s.root, func(entry os.DirEntry) (bool, error) {
		name := entry.Name()
		if !entry.IsDir() || !ValidName(name) {
			return true, nil
		}
		out.Tenants++
		if err := cleanDirectory(ctx, s.objectDir(name), true, &out); err != nil {
			return false, fmt.Errorf("clean objects for %s: %w", name, err)
		}
		if err := cleanDirectory(ctx, s.manifestDir(name), false, &out); err != nil {
			return false, fmt.Errorf("clean plans for %s: %w", name, err)
		}
		return true, nil
	})
	if err != nil {
		return out, err
	}
	files, bytes, err := s.sweepUploadTemps(ctx)
	out.Files += files
	out.Bytes += bytes
	return out, err
}

func cleanDirectory(ctx context.Context, dir string, objects bool, out *Cleanup) error {
	previous := out.Files
	err := listBatches(ctx, dir, func(entry os.DirEntry) (bool, error) {
		if classify(entry.Name(), objects) != temporaryFile || entry.Type()&os.ModeType != 0 {
			return true, nil
		}
		fi, err := entry.Info()
		if os.IsNotExist(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if !fi.Mode().IsRegular() {
			return true, nil
		}
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
			if os.IsNotExist(err) {
				return true, nil
			}
			return false, err
		}
		out.Files++
		out.Bytes += fi.Size()
		return true, nil
	})
	if out.Files != previous {
		err = errors.Join(err, syncDir(dir))
	}
	return err
}

// scanUploads counts committed resumable upload parts. State records are
// metadata and contribute no payload bytes. The scan shares the per-tenant
// entry budget with the object and plan scans.
func scanUploads(ctx context.Context, dir string, budget int, out *TenantStorage) error {
	seen := 0
	return listBatches(ctx, dir, func(entry os.DirEntry) (bool, error) {
		if seen >= budget {
			out.Truncated = true
			return false, nil
		}
		seen++
		out.Scanned++
		fi, err := entry.Info()
		if os.IsNotExist(err) {
			out.Vanished++
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if !fi.Mode().IsRegular() {
			out.Unrecognized++
			return true, nil
		}
		name := entry.Name()
		if digest, ok := strings.CutSuffix(name, uploadPartSuffix); ok && ValidDigest(digest) {
			out.UploadFiles++
			out.UploadBytes += fi.Size()
		} else if !strings.HasSuffix(name, uploadStateSuffix) {
			out.Unrecognized++
		}
		return true, nil
	})
}
