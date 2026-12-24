// Package estado guarda o saldo que o canal enxerga, no Redis.
//
// Cada mensagem do hub traz o saldo ABSOLUTO e uma versão crescente. O canal só
// aplica se a versão for maior que a já guardada. Assim repetidas e mensagens
// fora de ordem não estragam o estado (I3), sem precisar de uma lista de ids.
package estado

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// scriptAplicar roda INTEIRO dentro do Redis, sem que nenhum outro comando se
// intrometa: conferir a versão e gravar viram uma única operação atômica
// (a mesma ideia do UPDATE ... WHERE do Postgres no hub).
// Devolve 1 se aplicou, 0 se ignorou (versão igual ou antiga).
var scriptAplicar = redis.NewScript(`
local atual = tonumber(redis.call('HGET', KEYS[1], 'versao') or '0')
if tonumber(ARGV[2]) > atual then
  redis.call('HSET', KEYS[1], 'disponivel', ARGV[1], 'versao', ARGV[2])
  return 1
end
return 0
`)

type Saldo struct {
	Disponivel int64
	Versao     int64
}

// LimitePadrao é o prazo máximo de cada operação no Redis. Sem ele, uma queda do Redis prende o
// canal por 20 segundos ou mais por mensagem (o cliente tenta conectar 5 vezes, até 5s cada), e
// como o consumidor processa uma mensagem por vez, a fila inteira para junto. Com prazo curto, a
// falha volta logo e quem decide o que fazer é o retry com espera do consumidor.
const LimitePadrao = 3 * time.Second

type Redis struct {
	rdb    *redis.Client
	canal  string
	limite time.Duration
}

func NovoRedis(rdb *redis.Client, canal string) *Redis {
	return &Redis{rdb: rdb, canal: canal, limite: LimitePadrao}
}

// AjustarTimeouts põe timeouts curtos no cliente, sem sobrescrever o que a URL já definiu.
// O prazo por operação (LimitePadrao) é o que garante o retorno; estes valores limitam o
// trabalho que o cliente continua fazendo em segundo plano (a documentação do go-redis avisa
// que a sequência de dials pode seguir depois do prazo do contexto).
func AjustarTimeouts(opt *redis.Options) {
	if opt.DialTimeout == 0 {
		opt.DialTimeout = time.Second
	}
	if opt.DialerRetries == 0 {
		opt.DialerRetries = 2 // o padrão é 5 tentativas
	}
	if opt.ReadTimeout == 0 {
		opt.ReadTimeout = 2 * time.Second
	}
	if opt.WriteTimeout == 0 {
		opt.WriteTimeout = 2 * time.Second
	}
	if opt.MaxRetries == 0 {
		opt.MaxRetries = 1 // o padrão é 3 repetições de comando
	}
}

func (r *Redis) chave(produtoID int64) string {
	return fmt.Sprintf("canal:%s:saldo:%d", r.canal, produtoID)
}

// Aplicar grava o saldo se a versão for maior que a atual. O booleano diz se
// foi aplicado (true) ou ignorado por ser repetido ou antigo (false).
func (r *Redis) Aplicar(ctx context.Context, produtoID, disponivel, versao int64) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.limite)
	defer cancel()
	n, err := scriptAplicar.Run(ctx, r.rdb, []string{r.chave(produtoID)}, disponivel, versao).Int()
	if err != nil {
		return false, fmt.Errorf("aplicar saldo no redis: %w", err)
	}
	return n == 1, nil
}

// Ler devolve o saldo guardado; o booleano é false se o produto ainda não existe.
func (r *Redis) Ler(ctx context.Context, produtoID int64) (Saldo, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.limite)
	defer cancel()
	vals, err := r.rdb.HMGet(ctx, r.chave(produtoID), "disponivel", "versao").Result()
	if err != nil {
		return Saldo{}, false, err
	}
	if vals[0] == nil || vals[1] == nil {
		return Saldo{}, false, nil
	}
	var s Saldo
	if _, err := fmt.Sscan(fmt.Sprint(vals[0]), &s.Disponivel); err != nil {
		return Saldo{}, false, err
	}
	if _, err := fmt.Sscan(fmt.Sprint(vals[1]), &s.Versao); err != nil {
		return Saldo{}, false, err
	}
	return s, true, nil
}
