package dblog

import (
	"log"
	"os"
	"regexp"
	"strings"
)

var logger = log.New(os.Stderr, "[dblog] ", log.LstdFlags)
var logEnabled = false

// SetLogger enables debug logging using the provided logger.
func SetLogger(l *log.Logger) {
	if l != nil {
		logger = l
	}
	logEnabled = true
}

func logf(format string, args ...any) {
	if !logEnabled {
		return
	}
	logger.Printf(format, args...)
}

func redactConnString(s string) string {
	re := regexp.MustCompile(`(?i)(password|pwd)\s*=\s*([^;]*)`)
	s = re.ReplaceAllString(s, "$1=***")
	// also normalize whitespace for safety
	return strings.TrimSpace(s)
}
