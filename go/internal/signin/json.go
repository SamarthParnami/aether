package signin

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// strictJSON reads exactly one JSON value. A field it does not know is an error: passing over a
// misspelled one would quietly do something else than what was asked.
func strictJSON(data []byte, into any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("there is something after it")
	}
	return nil
}

func readAll(r io.ReadCloser) ([]byte, error) {
	data, err := io.ReadAll(r)
	return data, errors.Join(err, r.Close())
}
