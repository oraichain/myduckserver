package pgserver

import (
	"regexp"
	"strings"
)

// QueryModifier is already defined as func(string) string
type QueryModifier func(string) string

// NewQueryReplacer returns a QueryModifier that replaces regex matches
func NewQueryReplacer(r *regexp.Regexp, replacementFunc func(match string, groups []string) string) QueryModifier {
	return func(query string) string {
		if replacementFunc == nil {
			return r.ReplaceAllString(query, "")
		}
		return r.ReplaceAllStringFunc(query, func(match string) string {
			groups := r.FindStringSubmatch(match)
			return replacementFunc(match, groups)
		})
	}
}

// Existing removers
var (
	pgIsNotInRegex = regexp.MustCompile(`<>\s*ALL\s*\(\s*'\{([^}]*)\}'::text\[\]\s*\)`)

	removeLocaleProvider = NewQueryReplacer(regexp.MustCompile(`(?i)LOCALE_PROVIDER = [^ ;]*`), nil)
	removeLocale         = NewQueryReplacer(regexp.MustCompile(`(?i)LOCALE = [^ ;]*`), nil)
	// Convert ALL('{…}'::text[]) to NOT IN ('…') for DuckDB
	allArrayToNotIn = NewQueryReplacer(
		pgIsNotInRegex,
		func(match string, groups []string) string {
			items := strings.Split(groups[1], ",")
			for i := range items {
				items[i] = "'" + strings.TrimSpace(items[i]) + "'"
			}
			return "NOT IN (" + strings.Join(items, ", ") + ")"
		},
	)
)
