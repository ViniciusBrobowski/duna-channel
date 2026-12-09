// Package estado guarda o saldo que o canal enxerga, no Redis.
//
// Cada mensagem do hub traz o saldo ABSOLUTO e uma versão crescente. O canal só
// aplica se a versão for maior que a já guardada. Assim repetidas e mensagens
// fora de ordem não estragam o estado (I3), sem precisar de uma lista de ids.
package estado

import (
	"context"
	"fmt"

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

type Redis struct {
	rdb   *redis.Client
	canal string
}

func NovoRedis(rdb *redis.Client, canal string) *Redis {
	return &Redis{rdb: rdb, canal: canal}
}

func (r *Redis) chave(produtoID int64) string {
	return fmt.Sprintf("canal:%s:saldo:%d", r.canal, produtoID)
}

// Aplicar grava o saldo se a versão for maior que a atual. O booleano diz se
// foi aplicado (true) ou ignorado por ser repetido ou antigo (false).
func (r *Redis) Aplicar(ctx context.Context, produtoID, disponivel, versao int64) (bool, error) {
	n, err := scriptAplicar.Run(ctx, r.rdb, []string{r.chave(produtoID)}, disponivel, versao).Int()
	if err != nil {
		return false, fmt.Errorf("aplicar saldo no redis: %w", err)
	}
	return n == 1, nil
}

// Ler devolve o saldo guardado; o booleano é false se o produto ainda não existe.
func (r *Redis) Ler(ctx context.Context, produtoID int64) (Saldo, bool, error) {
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
