package scenario

import (
	"errors"
	"fmt"
	"io"
	"os"

	"go.yaml.in/yaml/v3"
)

func Load(path string) (*Scenario, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf(
			"open scenario %q: %w", path, err,
		)
	}
	defer file.Close()

	sc, err := Decode(file)
	if err != nil {
		return nil, fmt.Errorf(
			"load scenario %q: %w", path, err,
		)
	}

	return sc, nil
}

func Decode(reader io.Reader) (*Scenario, error) {
	decoder := yaml.NewDecoder(reader)
	decoder.KnownFields(true)

	var sc *Scenario

	if err := decoder.Decode(&sc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New(
				"scenario document is empty",
			)
		}

		return nil, fmt.Errorf(
			"decode scenario: %w", err,
		)
	}

	if sc == nil {
		return nil, errors.New(
			"scenario document is empty",
		)
	}

	var extra any

	err := decoder.Decode(&extra)

	switch {
	case err == nil:
		return nil, errors.New(
			"multiple YAML documents are not supported",
		)
	case !errors.Is(err, io.EOF):
		return nil, fmt.Errorf(
			"decode trailing document: %w", err,
		)
	}

	return sc, nil
}
