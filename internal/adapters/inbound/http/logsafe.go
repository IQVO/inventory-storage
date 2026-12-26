package http

import "strings"

// sanitizeForLog strips CR/LF from a value before it is logged, so it cannot
// start a forged log line (CWE-117).
func sanitizeForLog(s string) string {
	return strings.NewReplacer("\n", "", "\r", "").Replace(s)
}
