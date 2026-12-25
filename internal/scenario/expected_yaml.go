package scenario

import (
	"encoding/json"
	"strings"

	"go.yaml.in/yaml/v3"
)

func (c *ComponentConfig) UnmarshalYAML(node *yaml.Node) error {
	type plain ComponentConfig
	if err := node.Decode((*plain)(c)); err != nil {
		return err
	}
	// Params are decoded into any. Recover numeric literals from the YAML
	// nodes before JSON conditions are marshaled from rounded float64 values.
	restoreExpectedNumbers(node, c.Params, false)
	return nil
}

func restoreExpectedNumbers(node *yaml.Node, value any, expected bool) any {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	switch v := value.(type) {
	case map[string]any:
		_, hasPath := v["path"]
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i].Value
			if child, ok := v[key]; ok {
				inExpected := expected || (hasPath && key == "expected")
				v[key] = restoreExpectedNumbers(node.Content[i+1], child, inExpected)
			}
		}
	case []any:
		for i, child := range v {
			v[i] = restoreExpectedNumbers(node.Content[i], child, expected)
		}
	case float64, string:
		if expected {
			return expectedScalar(node, value)
		}
	}
	return value
}

func expectedScalar(node *yaml.Node, original any) any {
	literal := node.Value
	switch {
	case node.Tag == "!!float":
		literal = strings.TrimPrefix(strings.ReplaceAll(literal, "_", ""), "+")
		// YAML allows a missing zero before or after the decimal point.
		if strings.HasPrefix(literal, ".") {
			literal = "0" + literal
		} else if strings.HasPrefix(literal, "-.") {
			literal = "-0" + literal[1:]
		}
		if strings.HasSuffix(literal, ".") {
			literal += "0"
		}
	case node.Tag == "!!str" && node.Style == 0:
		// YAML resolves numbers outside float64 range as plain strings.
		if literal == "" || !strings.ContainsRune("-0123456789", rune(literal[0])) {
			return original
		}
	default:
		return original
	}
	if json.Valid([]byte(literal)) {
		return json.Number(literal)
	}
	return original
}
