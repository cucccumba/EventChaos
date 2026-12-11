package scenario

import (
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"
)

func substituteEnv(
	node *yaml.Node,
	lookup EnvLookup,
) error {
	if node == nil {
		return nil
	}

	switch node.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range node.Content {
			if err := substituteEnv(child, lookup); err != nil {
				return err
			}
		}

	case yaml.MappingNode:
		for i := 1; i < len(node.Content); i += 2 {
			if err := substituteEnv(
				node.Content[i],
				lookup,
			); err != nil {
				return err
			}
		}

	case yaml.ScalarNode:
		return substituteScalar(node, lookup)

	case yaml.AliasNode:
		// Anchored values are processed at their declaration.
		// Do not expand them again through aliases.
		return nil
	}

	return nil
}

func substituteScalar(
	node *yaml.Node,
	lookup EnvLookup,
) error {
	if node.Tag != "!!str" {
		return nil
	}

	if !strings.Contains(node.Value, "$") {
		return nil
	}

	value, err := expandEnv(node.Value, lookup)
	if err != nil {
		return fmt.Errorf(
			"line %d, column %d: %w",
			node.Line,
			node.Column,
			err,
		)
	}

	node.Value = value

	// Preserve explicitly quoted and tagged strings.
	if node.Style != 0 {
		return nil
	}

	node.Tag = inferScalarTag(value)

	return nil
}

func inferScalarTag(value string) string {
	if value == "" {
		return "!!str"
	}

	var doc yaml.Node

	if err := yaml.Unmarshal(
		[]byte(value),
		&doc,
	); err != nil {
		return "!!str"
	}

	if len(doc.Content) != 1 {
		return "!!str"
	}

	node := doc.Content[0]

	if node.Kind != yaml.ScalarNode ||
		node.Value != value ||
		node.Style != 0 {
		return "!!str"
	}

	switch node.Tag {
	case "!!int", "!!float", "!!bool":
		return node.Tag

	default:
		return "!!str"
	}
}
