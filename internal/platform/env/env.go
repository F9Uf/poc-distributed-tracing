// Package env reads configuration from environment variables.
package env

import "os"

// Or returns the value of the environment variable key, or def when it is
// unset or empty.
func Or(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
