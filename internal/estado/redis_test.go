package estado_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/ViniciusBrobowski/duna-channel/internal/estado"
)

// Teste de integração: precisa de um Redis (REDIS_URL). Sem ele, é pulado.
func novoEstado(t *testing.T) *estado.Redis {
	t.Helper()
	url := os.Getenv("REDIS_URL")
	if url == "" {
		t.Skip("REDIS_URL não definida; pulando teste de integração")
	}
	opt, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opt)
	t.Cleanup(func() { rdb.Close() })
	// Nome de canal único: os testes não se enxergam entre si.
	return estado.NovoRedis(rdb, fmt.Sprintf("teste-%d", rand.Int64()))
}

func TestAplicar_SoAplicaVersaoMaior(t *testing.T) {
	e := novoEstado(t)
	ctx := context.Background()
	passos := []struct {
		versao, disponivel int64
		aplicado           bool
	}{
		{5, 100, true},  // primeira: aplica
		{5, 100, false}, // repetida: ignora
		{3, 999, false}, // antiga: ignora, mesmo com saldo diferente
		{4, 888, false}, // antiga: ignora
		{6, 90, true},   // nova: aplica
	}
	for _, p := range passos {
		got, err := e.Aplicar(ctx, 1, p.disponivel, p.versao)
		if err != nil || got != p.aplicado {
			t.Fatalf("versao %d: aplicado=%v err=%v; esperava %v", p.versao, got, err, p.aplicado)
		}
	}
	s, ok, err := e.Ler(ctx, 1)
	if err != nil || !ok || s.Versao != 6 || s.Disponivel != 90 {
		t.Errorf("estado final = %+v ok=%v err=%v; esperava versao 6, disponivel 90", s, ok, err)
	}
}

func TestLer_ProdutoInexistente(t *testing.T) {
	e := novoEstado(t)
	if _, ok, err := e.Ler(context.Background(), 42); err != nil || ok {
		t.Errorf("ok=%v err=%v; esperava ok=false", ok, err)
	}
}

// Várias goroutines aplicando versões fora de ordem ao mesmo tempo: o estado
// final tem de ser sempre o da maior versão. Prova que o script é atômico.
func TestAplicar_ConcorrenteFicaNaMaiorVersao(t *testing.T) {
	const total = 200
	e := novoEstado(t)
	ctx := context.Background()

	ordem := rand.Perm(total) // versões 1..total, embaralhadas
	var wg sync.WaitGroup
	for _, i := range ordem {
		versao := int64(i + 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			// saldo = 1000 - versão: cada versão tem um saldo diferente e conhecido
			if _, err := e.Aplicar(ctx, 1, 1000-versao, versao); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()

	s, ok, err := e.Ler(ctx, 1)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if s.Versao != total || s.Disponivel != 1000-total {
		t.Errorf("estado final = %+v; esperava versao %d e disponivel %d", s, total, 1000-total)
	}
}
