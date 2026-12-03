// Package helper_test verifies the behavior of the internal helper package.
package helper_test

import (
	"testing"

	"github.com/fredcamps/charmego/internal/helper"
)

// TestSanitize verifies that Sanitize normalizes whitespace and letter casing.
func TestSanitize(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "empty", input: "", want: ""},
		{name: "lowercase", input: "hello", want: "hello"},
		{name: "uppercase", input: "HELLO", want: "hello"},
		{name: "mixed case", input: "HeLLo WoRLd", want: "hello world"},
		{name: "surrounding whitespace", input: "  Item1 Description  ", want: "item1 description"},
		{name: "whitespace only", input: " \t\n\r ", want: ""},
		{name: "unicode", input: "  ÄBC  ", want: "äbc"},
		{name: "numbers and punctuation", input: "  Item-123!  ", want: "item-123!"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := helper.Sanitize(tt.input); got != tt.want {
				t.Errorf("Sanitize(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}
