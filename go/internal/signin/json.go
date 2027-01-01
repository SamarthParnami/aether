package signin

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
)

// strictJSON reads exactly one JSON value, whose objects have only these fields, spelled just so, and
// each once. Passing over a field would quietly do something else than what somebody wrote, and so would
// encoding/json by itself: it takes "LEAKED" for "leaked", and the last of two.
func strictJSON(data []byte, into any, fields ...string) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields() // for a field that is in the wrong object
	if err := dec.Decode(into); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("there is something after it")
	}
	return checkFields(json.NewDecoder(bytes.NewReader(data)), fields)
}

// checkFields walks the next value.
func checkFields(dec *json.Decoder, allowed []string) error {
	start, err := dec.Token()
	if err != nil {
		return err
	}
	if start != json.Delim('{') && start != json.Delim('[') {
		return nil
	}
	var seen []string
	for dec.More() {
		if start == json.Delim('{') {
			tok, err := dec.Token()
			if err != nil {
				return err
			}
			name, _ := tok.(string)
			switch {
			case !slices.Contains(allowed, name):
				return fmt.Errorf("unknown field %q", name)
			case slices.Contains(seen, name):
				return errors.New("it has a field twice")
			}
			seen = append(seen, name)
		}
		if err := checkFields(dec, allowed); err != nil {
			return err
		}
	}
	_, err = dec.Token() // the end of it
	return err
}
