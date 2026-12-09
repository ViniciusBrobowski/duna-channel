package consumidor

import (
	"errors"
	"testing"
)

func TestDecodificar(t *testing.T) {
	tests := []struct {
		nome    string
		corpo   string
		invalid bool
	}{
		{"válido", `{"produto_id":1,"disponivel":8,"versao":3}`, false},
		{"saldo zero é válido", `{"produto_id":1,"disponivel":0,"versao":3}`, false},
		{"campos extras são aceitos", `{"produto_id":1,"disponivel":8,"versao":3,"reserva_id":9}`, false},
		{"json quebrado", `{`, true},
		{"vazio", ``, true},
		{"sem produto", `{"disponivel":8,"versao":3}`, true},
		{"saldo negativo", `{"produto_id":1,"disponivel":-1,"versao":3}`, true},
		{"versão zero", `{"produto_id":1,"disponivel":8,"versao":0}`, true},
		{"tipo errado", `{"produto_id":"um","disponivel":8,"versao":3}`, true},
	}
	for _, tc := range tests {
		t.Run(tc.nome, func(t *testing.T) {
			_, err := decodificar([]byte(tc.corpo))
			if tc.invalid != errors.Is(err, ErrAvisoInvalido) {
				t.Errorf("err = %v; invalid esperado = %v", err, tc.invalid)
			}
		})
	}
}
