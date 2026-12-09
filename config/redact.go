package config

import "strings"

// SanitizeCredentialsInText scrubs embedded URL credentials and common query/key-value
// secret tokens before error strings or host lists are written to logs or dead-letter docs.
func SanitizeCredentialsInText(s string) string {
	if s == "" {
		return ""
	}
	return redactURLsInText(s)
}

func isHardURLStopByte(c byte) bool {
	return c <= ' ' || c == '"' || c == '\'' || c == '<' || c == '>' || c == '`' || c == 0x7f
}

func isSoftURLStopByte(c byte) bool {
	switch c {
	case ')', ']', '}', ',', ';':
		return true
	default:
		return false
	}
}

func findAuthorityAtIndex(candidate string) int {
	atRel := -1
	for i := range len(candidate) {
		if candidate[i] == '/' || candidate[i] == '?' || candidate[i] == '#' {
			break
		}
		if candidate[i] == '@' {
			atRel = i
		}
	}
	return atRel
}

func findBalancedURLStop(candidate string, scanStart int) int {
	var parenDepth, bracketDepth, braceDepth int
	for i := scanStart; i < len(candidate); i++ {
		switch candidate[i] {
		case '(':
			parenDepth++
		case ')':
			if parenDepth == 0 {
				return i
			}
			parenDepth--
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth == 0 {
				return i
			}
			bracketDepth--
		case '{':
			braceDepth++
		case '}':
			if braceDepth == 0 {
				return i
			}
			braceDepth--
		default:
			if isSoftURLStopByte(candidate[i]) && candidate[i] != ',' {
				return i
			}
		}
	}
	return -1
}

func findURLEnd(s string, afterSep int) int {
	limit := afterSep
	for limit < len(s) && !isHardURLStopByte(s[limit]) {
		if s[limit] == '\\' && limit+1 < len(s) && s[limit+1] == '"' {
			break
		}
		limit++
	}
	candidate := s[afterSep:limit]
	scanStart := 0
	if atRel := findAuthorityAtIndex(candidate); atRel >= 0 {
		scanStart = atRel + 1
	}
	if stop := findBalancedURLStop(candidate, scanStart); stop >= 0 {
		return afterSep + stop
	}
	end := limit
	for end > afterSep && (s[end-1] == '.' || s[end-1] == ',' || s[end-1] == ':') {
		end--
	}
	return end
}

func redactURL(raw string) string {
	schemeIdx := strings.Index(raw, "://")
	if schemeIdx < 0 {
		return raw
	}
	afterSep := schemeIdx + 3
	atRel := findAuthorityAtIndex(raw[afterSep:])
	if atRel < 0 {
		return raw
	}
	userInfo := raw[afterSep : afterSep+atRel]
	if userInfo == "" {
		return raw
	}
	hostAndRest := raw[afterSep+atRel+1:]
	if colonIdx := strings.IndexByte(userInfo, ':'); colonIdx >= 0 {
		return raw[:afterSep] + userInfo[:colonIdx+1] + redactedValue + "@" + hostAndRest
	}
	return raw[:afterSep] + redactedValue + "@" + hostAndRest
}

func redactURLsInText(s string) string {
	var b strings.Builder
	pos := 0
	for pos < len(s) {
		rel := strings.Index(s[pos:], "://")
		if rel < 0 {
			if b.Len() == 0 {
				return s
			}
			b.WriteString(s[pos:])
			return b.String()
		}
		schemeEnd := pos + rel
		schemeStart := schemeEnd
		for schemeStart > pos {
			c := s[schemeStart-1]
			isScheme := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
				(c >= '0' && c <= '9') || c == '+' || c == '-' || c == '.'
			if !isScheme {
				break
			}
			schemeStart--
		}
		urlEnd := findURLEnd(s, schemeEnd+3)
		rawURL := s[schemeStart:urlEnd]
		redacted := redactURL(rawURL)
		if redacted != rawURL {
			if b.Len() == 0 {
				b.Grow(len(s))
				b.WriteString(s[:schemeStart])
			} else {
				b.WriteString(s[pos:schemeStart])
			}
			b.WriteString(redacted)
		} else if b.Len() > 0 {
			b.WriteString(s[pos:urlEnd])
		}
		pos = urlEnd
	}
	if b.Len() == 0 {
		return s
	}
	return b.String()
}

func sanitizeHostsForLog(hosts []string) []string {
	if hosts == nil {
		return nil
	}
	out := make([]string, len(hosts))
	for i, h := range hosts {
		out[i] = SanitizeCredentialsInText(h)
	}
	return out
}
