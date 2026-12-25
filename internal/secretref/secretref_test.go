package secretref_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/mrz1836/go-flywheel/internal/secretref"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// values are the secrets the tests expand.
func values() map[string]string {
	return map[string]string{
		"token":  "hunter2-hunter2",
		"other":  "correct horse",
		"nested": "a ${secret:token} b",
		"open":   "${secret:",
		"dollar": "ends in $",
	}
}

// expand returns text with the references to values replaced.
func expand(text string) (string, error) {
	return secretref.Expand(text, func(name string) (string, error) { return values()[name], nil })
}

func TestReferencesAreExpanded(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		text  string
		want  string
		names []string
	}{
		{"empty", "", "", nil},
		{"no reference", "plain $HOME ${HOME} $5 }", "plain $HOME ${HOME} $5 }", nil},
		{"almost a reference", "${secret} $secret:token {secret:token}", "${secret} $secret:token {secret:token}", nil},
		{"the whole text", "${secret:token}", "hunter2-hunter2", []string{"token"}},
		{"part of a text", "Bearer ${secret:token}!", "Bearer hunter2-hunter2!", []string{"token"}},
		{
			"several", "${secret:token}${secret:other}, ${secret:token}", "hunter2-hunter2correct horse, hunter2-hunter2",
			[]string{"token", "other", "token"},
		},
		{"a value that holds a reference", "${secret:nested}", "a ${secret:token} b", []string{"nested"}},
		{"a value that opens a reference", "${secret:open}token}", "${secret:token}", []string{"open"}},
		{"a value that ends in the escape", "${secret:dollar}${secret:token}", "ends in $hunter2-hunter2", []string{"dollar", "token"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := expand(tt.text)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			names, err := secretref.Names(tt.text)
			require.NoError(t, err)
			assert.Equal(t, tt.names, names)
		})
	}
}

func TestLiteralReferenceIsEscaped(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		text  string
		want  string
		names []string
	}{
		{"a reference", "$${secret:token}", "${secret:token}", nil},
		{"inside a text", "a $${secret:absent} b", "a ${secret:absent} b", nil},
		{"what would be malformed", "$${secret:", "${secret:", nil},
		{"only the nearest dollar is dropped", "$$${secret:token}", "$${secret:token}", nil},
		{"beside a reference", "$${secret:token}=${secret:token}", "${secret:token}=hunter2-hunter2", []string{"token"}},
		{"after a reference", "${secret:token}$${secret:token}", "hunter2-hunter2${secret:token}", []string{"token"}},
		{"around a reference", "$${secret:${secret:token}}", "${secret:hunter2-hunter2}", []string{"token"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := expand(tt.text)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			names, err := secretref.Names(tt.text)
			require.NoError(t, err)
			assert.Equal(t, tt.names, names)
		})
	}
}

func TestMalformedReference(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		text  string
		names []string // the references around the malformed one
	}{
		{"no name", "${secret:}", nil},
		{"a space", "${secret:to ken}", nil},
		{"a dot", "${secret:to.ken}", nil},
		{"a name too long", "${secret:" + strings.Repeat("n", 65) + "}", nil},
		{"never closed", "Bearer ${secret:token", nil},
		{"one inside another", "${secret:to${secret:token}}", []string{"token"}},
		{"between two good ones", "${secret:token} ${secret:x y} ${secret:other}", []string{"token", "other"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := expand(tt.text)
			require.ErrorIs(t, err, secretref.ErrMalformed)
			assert.Empty(t, got)
			names, err := secretref.Names(tt.text)
			require.ErrorIs(t, err, secretref.ErrMalformed)
			assert.Equal(t, tt.names, names)
		})
	}
}

func TestExpandReturnsTheErrorOfAValue(t *testing.T) {
	t.Parallel()
	cause := errors.New("file not found")
	got, err := secretref.Expand("Bearer ${secret:token}", func(string) (string, error) { return "partial", cause })
	require.ErrorIs(t, err, cause)
	assert.Empty(t, got)
}

func TestValidName(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]bool{
		"api_token": true, "Api-Token_2": true, "1": true, strings.Repeat("n", 64): true,
		"": false, strings.Repeat("n", 65): false, "api token": false, "api.token": false, "api}": false, "clé": false, "token\n": false,
	} {
		assert.Equal(t, want, secretref.ValidName(name), "%q", name)
	}
}
