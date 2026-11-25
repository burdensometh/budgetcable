package policy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

func decodeStrict(raw []byte, dst any) error {
	scan := json.NewDecoder(bytes.NewReader(raw))
	scan.UseNumber()
	if err := validateValue(scan, 0); err != nil {
		return err
	}
	if _, err := scan.Token(); err != io.EOF {
		return fmt.Errorf("expected one JSON document")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

func validateValue(dec *json.Decoder, depth int) error {
	if depth > 24 {
		return fmt.Errorf("JSON depth exceeds limit")
	}
	token, err := dec.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'):
		used := make(map[string]bool)
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			field, ok := key.(string)
			if !ok || used[field] {
				return fmt.Errorf("repeated or invalid object key %q", field)
			}
			used[field] = true
			if err := validateValue(dec, depth+1); err != nil {
				return err
			}
		}
	case json.Delim('['):
		for dec.More() {
			if err := validateValue(dec, depth+1); err != nil {
				return err
			}
		}
	default:
		return nil
	}
	_, err = dec.Token()
	return err
}
