// Pacote saude expõe o /healthz usado como readiness probe no Kubernetes.
//
// O canal só está "pronto" quando (1) o consumidor já está consumindo da fila e
// (2) o Redis responde. Assim, numa troca de versão o pod antigo só sai depois
// que o novo consegue trabalhar de verdade.
package saude

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"
)

type Saude struct {
	consumindo atomic.Bool
	// Redis verifica a dependência; nil significa "sem verificação extra".
	Redis func(ctx context.Context) error
}

// MarcarConsumindo é chamado pelo consumidor quando começa a receber mensagens.
func (s *Saude) MarcarConsumindo() { s.consumindo.Store(true) }

func (s *Saude) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if !s.consumindo.Load() {
			http.Error(w, "consumidor ainda não está consumindo", http.StatusServiceUnavailable)
			return
		}
		if s.Redis != nil {
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := s.Redis(ctx); err != nil {
				http.Error(w, "redis indisponível", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

// Servir sobe o servidor HTTP e o encerra quando o contexto terminar.
func (s *Saude) Servir(ctx context.Context, addr string) {
	srv := &http.Server{Addr: addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(c)
	}()
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("servidor de saúde parou", "erro", err)
		}
	}()
}
