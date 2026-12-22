package saude

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func status(t *testing.T, s *Saude) int {
	t.Helper()
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	return rec.Code
}

func TestHealthz(t *testing.T) {
	s := &Saude{}
	if got := status(t, s); got != http.StatusServiceUnavailable {
		t.Fatalf("antes de consumir: %d, quero 503", got)
	}
	s.MarcarConsumindo()
	if got := status(t, s); got != http.StatusOK {
		t.Fatalf("consumindo: %d, quero 200", got)
	}
	s.Redis = func(context.Context) error { return errors.New("fora") }
	if got := status(t, s); got != http.StatusServiceUnavailable {
		t.Fatalf("redis fora: %d, quero 503", got)
	}
	s.Redis = func(context.Context) error { return nil }
	if got := status(t, s); got != http.StatusOK {
		t.Fatalf("redis ok: %d, quero 200", got)
	}
}
