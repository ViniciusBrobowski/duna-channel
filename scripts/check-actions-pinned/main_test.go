package main

import "testing"

// Teste de tabela: o idioma de Go para vários casos na mesma função.
func TestCheckUses(t *testing.T) {
	const sha = "11bd71901bbe5b1630ceea73d27597364c9af683"

	tests := []struct {
		name    string
		value   string
		wantBad bool // true = deve reportar problema
	}{
		{"hash completo", "actions/checkout@" + sha, false},
		{"hash entre aspas", `"actions/checkout@` + sha + `"`, false},
		{"tag", "actions/checkout@v4", true},
		{"branch", "actions/checkout@main", true},
		{"sem ref", "actions/checkout", true},
		{"hash curto", "actions/checkout@11bd719", true},
		{"hash em maiúsculas", "actions/checkout@" + "11BD71901BBE5B1630CEEA73D27597364C9AF683", true},
		{"ação local", "./.github/actions/minha", false},
		{"docker", "docker://alpine:3.20", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := checkUses(tc.value)
			if (got != "") != tc.wantBad {
				t.Errorf("checkUses(%q) = %q; wantBad=%v", tc.value, got, tc.wantBad)
			}
		})
	}
}
