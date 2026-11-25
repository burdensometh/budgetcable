package cursor

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

var (
	ErrRange         = errors.New("malformed byte range")
	ErrUnsatisfiable = errors.New("byte range does not intersect artifact")
	ErrMultiple      = errors.New("multiple byte ranges are unsupported")
	ErrTag           = errors.New("malformed entity tag")
)

type Span struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

func (p Span) Length() int64 {
	return p.End - p.Start
}

func (p Span) ContentRange(total int64) string {
	return fmt.Sprintf("bytes %d-%d/%d", p.Start, p.End-1, total)
}

func MissingRange(total int64) string {
	return fmt.Sprintf("bytes */%d", total)
}

func readNumber(s string) (int64, error) {
	if len(s) == 0 {
		return 0, ErrRange
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, ErrRange
		}
	}
	u, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, ErrRange
	}
	return u, nil
}

func ParseRange(raw string, total int64) (Span, error) {
	if total <= 0 || !strings.HasPrefix(raw, "bytes=") {
		return Span{}, ErrRange
	}
	spec := strings.TrimSpace(strings.TrimPrefix(raw, "bytes="))
	if strings.Contains(spec, ",") {
		return Span{}, ErrMultiple
	}
	first, last, ok := strings.Cut(spec, "-")
	if !ok {
		return Span{}, ErrRange
	}
	if first == "" {
		suffix, err := readNumber(last)
		if err != nil {
			return Span{}, err
		}
		if suffix == 0 {
			return Span{}, ErrUnsatisfiable
		}
		return Span{Start: total - min(total, suffix), End: total}, nil
	}
	start, err := readNumber(first)
	if err != nil {
		return Span{}, err
	}
	end := total
	if last != "" {
		inclusive, e := readNumber(last)
		if e != nil {
			return Span{}, e
		}
		if inclusive < start {
			return Span{}, ErrUnsatisfiable
		}
		if inclusive < total {
			end = inclusive + 1
		}
	}
	if start >= total {
		return Span{}, ErrUnsatisfiable
	}
	return Span{Start: start, End: end}, nil
}

type Entity struct {
	ETag     string
	Modified time.Time
	Length   int64
}

type Decision struct {
	Status  int
	Span    Span
	Partial bool
	Detail  error
}

func full(entity Entity) Decision {
	return Decision{Status: http.StatusOK, Span: Span{End: entity.Length}}
}

func Decide(h http.Header, e Entity) Decision {
	lastChanged := e.Modified.UTC().Truncate(time.Second)
	if v := joinHeaders(h, "If-Match"); v != "" {
		ok, err := matches(v, e.ETag, false)
		if err != nil {
			return Decision{Status: http.StatusBadRequest, Detail: err}
		}
		if !ok {
			return Decision{Status: http.StatusPreconditionFailed}
		}
	} else if date, err := http.ParseTime(h.Get("If-Unmodified-Since")); err == nil && lastChanged.After(date) {
		return Decision{Status: http.StatusPreconditionFailed}
	}
	if v := joinHeaders(h, "If-None-Match"); v != "" {
		ok, err := matches(v, e.ETag, true)
		if err != nil {
			return Decision{Status: http.StatusBadRequest, Detail: err}
		}
		if ok {
			return Decision{Status: http.StatusNotModified}
		}
	} else if date, err := http.ParseTime(h.Get("If-Modified-Since")); err == nil && !lastChanged.After(date) {
		return Decision{Status: http.StatusNotModified}
	}
	raw := joinHeaders(h, "Range")
	if raw == "" {
		return full(e)
	}
	unit, _, hasEquals := strings.Cut(raw, "=")
	if hasEquals && unit != "bytes" {
		return full(e)
	}
	if guard := h.Get("If-Range"); guard != "" && !rangeGuard(guard, e.ETag, lastChanged) {
		return full(e)
	}
	span, err := ParseRange(raw, e.Length)
	if err != nil {
		status := http.StatusRequestedRangeNotSatisfiable
		if errors.Is(err, ErrRange) {
			status = http.StatusBadRequest
		}
		return Decision{Status: status, Detail: err}
	}
	return Decision{Status: http.StatusPartialContent, Span: span, Partial: true}
}

func joinHeaders(h http.Header, k string) string {
	return strings.Join(h.Values(k), ",")
}

func rangeGuard(raw, tag string, modified time.Time) bool {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "\"") {
		return raw == tag
	}
	date, err := http.ParseTime(raw)
	return err == nil && date.Equal(modified)
}

func matches(raw, tag string, weak bool) (bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "*" {
		return true, nil
	}
	var matched, seen bool
	for len(raw) > 0 {
		raw = strings.TrimLeft(raw, " \t")
		candidate, rest, isWeak, err := parseTag(raw)
		if err != nil {
			return false, err
		}
		if candidate == tag && (weak || !isWeak) {
			matched = true
		}
		seen = true
		rest = strings.TrimLeft(rest, " \t")
		if rest == "" {
			return matched, nil
		}
		if rest[0] != ',' {
			return false, ErrTag
		}
		raw = rest[1:]
	}
	if !seen {
		return false, ErrTag
	}
	return false, ErrTag
}

func parseTag(raw string) (tag, rest string, weak bool, err error) {
	if strings.HasPrefix(raw, "W/") {
		weak = true
		raw = raw[2:]
	}
	if len(raw) < 2 || raw[0] != '"' {
		return "", "", false, ErrTag
	}
	for i := 1; i < len(raw); i++ {
		b := raw[i]
		if b == '"' {
			return raw[:i+1], raw[i+1:], weak, nil
		}
		if b < 0x21 || b == 0x7f {
			break
		}
	}
	return "", "", false, ErrTag
}
