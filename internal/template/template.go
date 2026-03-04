package template

import (
	"fmt"
	"regexp"
	"strings"
)

var placeholderRE = regexp.MustCompile(`\{\{\s*([a-zA-Z0-9_]+)\s*\}\}`)

// Render replaces placeholders like {{name}} using vars.
// If a placeholder key is missing, Render returns an error.
func Render(tpl string, vars map[string]string) (string, error) {
	if tpl == "" {
		return "", nil
	}
	if vars == nil {
		vars = map[string]string{}
	}

	matches := placeholderRE.FindAllStringSubmatchIndex(tpl, -1)
	if len(matches) == 0 {
		return tpl, nil
	}

	var b strings.Builder
	b.Grow(len(tpl) + 32)

	missing := map[string]struct{}{}

	last := 0
	for _, m := range matches {
		fullStart, fullEnd := m[0], m[1]
		keyStart, keyEnd := m[2], m[3]

		b.WriteString(tpl[last:fullStart])

		key := tpl[keyStart:keyEnd]
		val, ok := vars[key]
		if !ok {
			missing[key] = struct{}{}
			b.WriteString("") // keep deterministic output
		} else {
			b.WriteString(val)
		}

		last = fullEnd
	}

	b.WriteString(tpl[last:])

	if len(missing) > 0 {
		keys := make([]string, 0, len(missing))
		for k := range missing {
			keys = append(keys, k)
		}
		return b.String(), fmt.Errorf("missing template variables: %s", strings.Join(keys, ","))
	}

	return b.String(), nil
}
