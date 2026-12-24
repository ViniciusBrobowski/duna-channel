package estado_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ViniciusBrobowski/duna-channel/internal/estado"
)

// servidorMudo aceita conexões e nunca responde: simula um Redis travado (rede ou processo
// parado), o pior caso para o canal, porque a conexão abre mas o comando nunca volta.
func servidorMudo(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { c.Close() })
		}
	}()
	return ln.Addr().String()
}

// Sem prazo, o Aplicar contra um Redis mudo levava vários segundos (o timeout de leitura
// padrão é 3s e o cliente repete o comando). Com o prazo por operação, volta logo com erro, e
// é esse erro que aciona o retry com espera do consumidor.
func TestAplicar_VoltaComErroQuandoORedisNaoResponde(t *testing.T) {
	opt, err := redis.ParseURL("redis://" + servidorMudo(t) + "/0")
	if err != nil {
		t.Fatal(err)
	}
	estado.AjustarTimeouts(opt)
	rdb := redis.NewClient(opt)
	t.Cleanup(func() { rdb.Close() })
	e := estado.NovoRedis(rdb, "teste-mudo")

	inicio := time.Now()
	_, err = e.Aplicar(context.Background(), 1, 10, 1)
	gasto := time.Since(inicio)

	if err == nil {
		t.Fatal("esperava erro com o Redis mudo")
	}
	if gasto > estado.LimitePadrao+time.Second {
		t.Fatalf("levou %s para falhar; o limite é %s", gasto, estado.LimitePadrao)
	}
	t.Logf("falhou em %s: %v", gasto.Round(time.Millisecond), err)
}

func TestAjustarTimeouts_NaoSobrescreveOQueAURLDefiniu(t *testing.T) {
	opt, err := redis.ParseURL("redis://localhost:6379/0?dial_timeout=7s&read_timeout=9s")
	if err != nil {
		t.Fatal(err)
	}
	estado.AjustarTimeouts(opt)
	if opt.DialTimeout != 7*time.Second || opt.ReadTimeout != 9*time.Second {
		t.Fatalf("a URL foi sobrescrita: dial=%s read=%s", opt.DialTimeout, opt.ReadTimeout)
	}
	if opt.DialerRetries != 2 || opt.WriteTimeout != 2*time.Second {
		t.Fatalf("padrões curtos não aplicados: retries=%d write=%s", opt.DialerRetries, opt.WriteTimeout)
	}
}
