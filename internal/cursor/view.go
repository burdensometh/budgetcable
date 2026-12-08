package cursor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"

	"budgetcable/internal/plan"
)

var (
	ErrView   = errors.New("inconsistent export view")
	ErrClosed = errors.New("export cursor closed")
)

type ReadCloserAt interface {
	io.ReaderAt
	io.Closer
}

type Opener func(tenant, digest string) (ReadCloserAt, int64, error)

func UseStore(s *plan.Store) Opener {
	return func(tenant, digest string) (ReadCloserAt, int64, error) {
		return s.OpenObject(tenant, digest)
	}
}

type Extent struct {
	Object       string `json:"object"`
	ObjectStart  int64  `json:"object_start"`
	LogicalStart int64  `json:"logical_start"`
	Length       int64  `json:"length"`
}

type View struct {
	Tenant   string
	Identity string
	Total    int64
	Span     Span
	extents  []Extent
}

func BuildView(m plan.Manifest, span Span) (View, error) {
	if m.Size <= 0 || span.Start < 0 || span.Start >= span.End || span.End > m.Size {
		return View{}, ErrView
	}
	view := View{Tenant: m.Tenant, Identity: m.Identity, Total: m.Size, Span: span}
	var logical int64
	for _, p := range m.Segments {
		if p.Length <= 0 || p.Offset < 0 || p.Length > m.Size-logical {
			return View{}, ErrView
		}
		end := logical + p.Length
		left, right := max(logical, span.Start), min(end, span.End)
		if left < right {
			view.extents = append(view.extents, Extent{
				Object:       p.Object,
				ObjectStart:  p.Offset + left - logical,
				LogicalStart: left,
				Length:       right - left,
			})
		}
		logical = end
	}
	if logical != m.Size || len(view.extents) == 0 {
		return View{}, ErrView
	}
	return view, nil
}

func (v View) Extents() []Extent {
	return append([]Extent(nil), v.extents...)
}

func (v View) Position(offset int64) (Extent, int64, bool) {
	idx := v.find(offset)
	if idx >= len(v.extents) || offset < v.Span.Start || offset >= v.Span.End {
		return Extent{}, 0, false
	}
	e := v.extents[idx]
	return e, e.ObjectStart + offset - e.LogicalStart, true
}

func (v View) find(offset int64) int {
	return sort.Search(len(v.extents), func(i int) bool {
		e := v.extents[i]
		return e.LogicalStart+e.Length > offset
	})
}

type Stats struct {
	ReadOps     uint64 `json:"read_ops"`
	Bytes       int64  `json:"read_bytes"`
	ObjectOpens uint64 `json:"object_opens"`
}

type Reader struct {
	view     View
	opener   Opener
	position int64
	current  ReadCloserAt
	digest   string
	size     int64
	stats    Stats
	closed   bool
}

func Open(view View, opener Opener) (*Reader, error) {
	if opener == nil || view.Span.Length() <= 0 || len(view.extents) == 0 {
		return nil, ErrView
	}
	return &Reader{view: view, opener: opener, position: view.Span.Start}, nil
}

func (r *Reader) Position() int64 {
	return r.position
}

// Seek repositions the reader at an export offset so spans whose buffered
// copies were reclaimed under memory pressure can be re-read from the
// immutable underlying objects. Only absolute seeks (io.SeekStart) are
// supported.
func (r *Reader) Seek(offset int64, whence int) (int64, error) {
	if r.closed {
		return 0, ErrClosed
	}
	if whence != io.SeekStart {
		return 0, fmt.Errorf("%w: only absolute seeks are supported", ErrView)
	}
	if offset < r.view.Span.Start || offset >= r.view.Span.End {
		return 0, fmt.Errorf("%w: seek %d outside span %d-%d", ErrView, offset, r.view.Span.Start, r.view.Span.End)
	}
	r.position = offset
	return offset, nil
}

func (r *Reader) Remaining() int64 {
	return r.view.Span.End - r.position
}

func (r *Reader) Stats() Stats {
	return r.stats
}

func (r *Reader) Read(ctx context.Context, dst []byte) (int, error) {
	if r.closed {
		return 0, ErrClosed
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if r.Remaining() == 0 {
		return 0, io.EOF
	}
	target := int(min(int64(len(dst)), r.Remaining()))
	used := 0
	idx := r.view.find(r.position)
	for used < target {
		if err := ctx.Err(); err != nil {
			return used, err
		}
		e := r.view.extents[idx]
		if err := r.selectObject(e.Object); err != nil {
			return used, fmt.Errorf("source for byte %d: %w", r.position, err)
		}
		delta := r.position - e.LogicalStart
		available := e.Length - delta
		count := int(min(available, int64(target-used)))
		physical := e.ObjectStart + delta
		if physical < 0 || int64(count) > r.size-physical {
			return used, fmt.Errorf("source for byte %d: %w", r.position, io.ErrUnexpectedEOF)
		}
		n, err := r.current.ReadAt(dst[used:used+count], physical)
		r.stats.ReadOps++
		used += n
		r.position += int64(n)
		r.stats.Bytes += int64(n)
		if n < count {
			if err == nil || errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return used, fmt.Errorf("read ended at byte %d: %w", r.position, err)
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return used, err
		}
		idx++
	}
	return used, nil
}

func (r *Reader) selectObject(digest string) error {
	if r.current != nil && r.digest == digest {
		return nil
	}
	if err := r.release(); err != nil {
		return err
	}
	f, size, err := r.opener(r.view.Tenant, digest)
	if err != nil {
		return err
	}
	r.current, r.size, r.digest = f, size, digest
	r.stats.ObjectOpens++
	return nil
}

func (r *Reader) release() error {
	if r.current == nil {
		return nil
	}
	err := r.current.Close()
	r.current, r.digest, r.size = nil, "", 0
	return err
}

func (r *Reader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	return r.release()
}
