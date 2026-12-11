package scenario

import (
	"bytes"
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
	return DecodeWithEnv(reader, os.LookupEnv)
}

func DecodeWithEnv(
	reader io.Reader,
	lookup EnvLookup,
) (*Scenario, error) {
	if lookup == nil {
		return nil, errors.New(
			"environment lookup is required",
		)
	}

	decoder := yaml.NewDecoder(reader)

	var doc yaml.Node

	if err := decoder.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New(
				"scenario document is empty",
			)
		}

		return nil, fmt.Errorf(
			"decode scenario: %w", err,
		)
	}

	if len(doc.Content) == 0 ||
		doc.Content[0].Tag == "!!null" {
		return nil, errors.New(
			"scenario document is empty",
		)
	}

	var extra yaml.Node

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

	if err := substituteEnv(&doc, lookup); err != nil {
		return nil, fmt.Errorf(
			"substitute environment: %w", err,
		)
	}

	data, err := yaml.Marshal(&doc)
	if err != nil {
		return nil, errors.New(
			"encode expanded scenario",
		)
	}

	strictDecoder := yaml.NewDecoder(
		bytes.NewReader(data),
	)
	strictDecoder.KnownFields(true)

	var sc *Scenario

	if err := strictDecoder.Decode(&sc); err != nil {
		return nil, fmt.Errorf(
			"decode scenario: %w", err,
		)
	}

	if sc == nil {
		return nil, errors.New(
			"scenario document is empty",
		)
	}

	return sc, nil
}
