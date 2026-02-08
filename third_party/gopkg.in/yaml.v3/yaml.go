package yaml

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Unmarshal is a minimal YAML subset decoder used by this repo to avoid
// external network downloads in restricted environments.
//
// Supported:
// - maps with "key: value" / "key:"
// - sequences with "- value" / "- key: value" / "- key:"
// - strings (quoted or unquoted), integers, floats, booleans
//
// This is NOT a full YAML implementation.
func Unmarshal(in []byte, out any) error {
	v, err := parseYAML(in)
	if err != nil {
		return err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(out); err != nil {
		// fall back for types expecting int/bool directly
		if err2 := json.Unmarshal(b, out); err2 != nil {
			return err
		}
	}
	return nil
}

type yamlLine struct {
	indent int
	text   string
}

func parseYAML(in []byte) (any, error) {
	lines := preprocessLines(string(in))
	if len(lines) == 0 {
		return map[string]any{}, nil
	}

	var root any
	if strings.HasPrefix(lines[0].text, "- ") {
		seq := []any{}
		root = &seq
	} else {
		root = map[string]any{}
	}

	type frame struct {
		indent int
		node   any // map[string]any or []any
	}
	stack := []frame{{indent: -1, node: root}}

	nextNonEmpty := func(i int) (yamlLine, bool) {
		for j := i + 1; j < len(lines); j++ {
			return lines[j], true
		}
		return yamlLine{}, false
	}

	for i := 0; i < len(lines); i++ {
		ln := lines[i]
		for len(stack) > 1 && ln.indent <= stack[len(stack)-1].indent {
			stack = stack[:len(stack)-1]
		}
		parent := stack[len(stack)-1].node

		if strings.HasPrefix(ln.text, "- ") {
			listPtr, ok := parent.(*[]any)
			if !ok {
				// If parent is a map key that was declared without a value, it should
				// have been initialized; otherwise treat as error.
				return nil, fmt.Errorf("yaml: sequence item without sequence parent at line %d", i+1)
			}
			list := *listPtr
			itemText := strings.TrimSpace(strings.TrimPrefix(ln.text, "- "))
			if itemText == "" {
				list = append(list, nil)
				*listPtr = list
				continue
			}
			if k, v, hasKV := splitKeyValue(itemText); hasKV {
				m := map[string]any{}
				if v == nil {
					// Decide container type from lookahead.
					if nn, ok := nextNonEmpty(i); ok && nn.indent > ln.indent {
						if strings.HasPrefix(strings.TrimSpace(nn.text), "- ") {
							seq := []any{}
							m[k] = &seq
						} else {
							m[k] = map[string]any{}
						}
					} else {
						m[k] = map[string]any{}
					}
				} else {
					m[k] = v
				}
				list = append(list, m)
				*listPtr = list

				// Push the list item's map so sibling keys (at higher indent) attach
				// to this item.
				stack = append(stack, frame{indent: ln.indent, node: m})

				// If the first key's value is a container, push it so deeper indents
				// attach to the nested structure. The key itself starts at ln.indent+2.
				if child, ok := m[k].(map[string]any); ok {
					stack = append(stack, frame{indent: ln.indent + 2, node: child})
				} else if child, ok := m[k].(*[]any); ok {
					stack = append(stack, frame{indent: ln.indent + 2, node: child})
				}
				continue
			}

			val := parseScalar(itemText)
			list = append(list, val)
			*listPtr = list
			continue
		}

		m, ok := parent.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("yaml: mapping without map parent at line %d", i+1)
		}
		key, val, hasKV := splitKeyValue(ln.text)
		if !hasKV {
			return nil, fmt.Errorf("yaml: expected key: value at line %d", i+1)
		}
		if val == nil {
			// Decide container type from lookahead.
			if nn, ok := nextNonEmpty(i); ok && nn.indent > ln.indent {
				if strings.HasPrefix(strings.TrimSpace(nn.text), "- ") {
					seq := []any{}
					m[key] = &seq
				} else {
					m[key] = map[string]any{}
				}
			} else {
				m[key] = map[string]any{}
			}
			stack = append(stack, frame{indent: ln.indent, node: m[key]})
			continue
		}
		m[key] = val
	}

	// Root may have been updated if it was a list; return current top node.
	return stack[0].node, nil
}

func preprocessLines(in string) []yamlLine {
	raw := strings.Split(in, "\n")
	out := make([]yamlLine, 0, len(raw))
	for _, line := range raw {
		line = strings.TrimRight(line, "\r\t ")
		if strings.TrimSpace(line) == "" {
			continue
		}
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		indent := 0
		for indent < len(line) && line[indent] == ' ' {
			indent++
		}
		if strings.ContainsRune(line[:indent], '\t') {
			continue
		}
		text := stripInlineComment(strings.TrimSpace(line))
		if text == "" {
			continue
		}
		out = append(out, yamlLine{indent: indent, text: text})
	}
	return out
}

func stripInlineComment(s string) string {
	inSingle := false
	inDouble := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\'':
			if !inDouble {
				inSingle = !inSingle
			}
		case '"':
			if !inSingle {
				inDouble = !inDouble
			}
		case '#':
			if !inSingle && !inDouble {
				return strings.TrimSpace(s[:i])
			}
		}
	}
	return strings.TrimSpace(s)
}

func splitKeyValue(s string) (key string, value any, ok bool) {
	idx := strings.IndexByte(s, ':')
	if idx <= 0 {
		return "", nil, false
	}
	key = strings.TrimSpace(s[:idx])
	rest := strings.TrimSpace(s[idx+1:])
	if key == "" {
		return "", nil, false
	}
	if rest == "" {
		return key, nil, true
	}
	return key, parseScalar(rest), true
}

func parseScalar(s string) any {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if s == "null" || s == "NULL" || s == "~" {
		return nil
	}
	if s == "true" || s == "True" || s == "TRUE" {
		return true
	}
	if s == "false" || s == "False" || s == "FALSE" {
		return false
	}
	if unq, ok := unquote(s); ok {
		return unq
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f
	}
	return s
}

func unquote(s string) (string, bool) {
	if len(s) < 2 {
		return "", false
	}
	if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
		u := s[1 : len(s)-1]
		if s[0] == '"' {
			u = strings.ReplaceAll(u, `\"`, `"`)
			u = strings.ReplaceAll(u, `\\`, `\`)
			u = strings.ReplaceAll(u, `\n`, "\n")
			u = strings.ReplaceAll(u, `\t`, "\t")
		} else {
			u = strings.ReplaceAll(u, `''`, `'`)
		}
		return u, true
	}
	return "", false
}

var ErrUnsupported = errors.New("yaml: unsupported feature")
