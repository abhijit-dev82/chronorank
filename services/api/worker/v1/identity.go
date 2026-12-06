package workerv1

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// ValidIdentity reports whether name can identify a scope, shard, replica, or process
// in the registry. Names occupy 1–256 UTF-8 bytes and may include interior
// spaces. Control characters and surrounding whitespace are invalid.
func ValidIdentity(name string) bool {
	return len(name) > 0 && len(name) <= 256 && utf8.ValidString(name) &&
		strings.TrimSpace(name) == name && strings.IndexFunc(name, unicode.IsControl) < 0
}
