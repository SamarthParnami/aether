package signin

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
)

// strictJSON reads exactly one JSON value. A field that it does not know, or that is there twice, is an
// error: passing over one would quietly do something else than what somebody wrote.
func strictJSON(data []byte, into any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("there is something after it")
	}
	return noFieldTwice(json.NewDecoder(bytes.NewReader(data)))
}

// noFieldTwice walks the next value. encoding/json takes the last of two fields with the same name, and
// fills it over what the first one left behind. It does not mind the case of a name, so "Leaked" is
// "leaked" here too.
func noFieldTwice(dec *json.Decoder) error {
	start, err := dec.Token()
	if err != nil {
		return err
	}
	if start != json.Delim('{') && start != json.Delim('[') {
		return nil
	}
	var fields []string
	for dec.More() {
		if start == json.Delim('{') {
			tok, err := dec.Token()
			if err != nil {
				return err
			}
			name, _ := tok.(string)
			if slices.ContainsFunc(fields, func(f string) bool { return strings.EqualFold(f, name) }) {
				return errors.New("it has a field twice")
			}
			fields = append(fields, name)
		}
		if err := noFieldTwice(dec); err != nil {
			return err
		}
	}
	_, err = dec.Token() // the end of it
	return err
}

func readAll(r io.ReadCloser) ([]byte, error) {
	data, err := io.ReadAll(r)
	return data, errors.Join(err, r.Close())
}
