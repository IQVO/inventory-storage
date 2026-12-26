package errdesc

import "strings"

// Line is Safe on one line, so quoted input cannot forge a log entry.
func Line(err error) string {
	return strings.ReplaceAll(strings.ReplaceAll(Safe(err), "\r", ""), "\n", "")
}
