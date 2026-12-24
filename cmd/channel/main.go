// Comando channel: canal simulado do Duna Cloud.
//
// Configuração por variáveis de ambiente (nada de segredo no código):
//
//	RABBITMQ_URL  URL AMQP do RabbitMQ (obrigatória)
//	REDIS_URL     URL do Redis (obrigatória)
//	CANAL         nome do canal; vira o nome da fila (padrão "canal-a")
//	CHAVE         routing key a escutar (padrão "saldo_alterado")
//	LENTO         espera antes de processar cada mensagem, ex.: "2s" (padrão: desligado)
//	DUPLICA       "true" entrega cada mensagem duas vezes (padrão: desligado)
//	SAUDE_ADDR    endereço do /healthz (padrão ":8080")
//	ESPERAS       esperas entre tentativas, ex.: "1s,5s,30s" (padrão); cada item é um retry
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ViniciusBrobowski/duna-channel/internal/consumidor"
	"github.com/ViniciusBrobowski/duna-channel/internal/estado"
	"github.com/ViniciusBrobowski/duna-channel/internal/saude"
)

func main() {
	if err := executar(); err != nil {
		slog.Error("encerrando com erro", "erro", err)
		os.Exit(1)
	}
}

func padrao(chave, valor string) string {
	if v := os.Getenv(chave); v != "" {
		return v
	}
	return valor
}

// esperas lê ESPERAS, uma lista de durações separadas por vírgula (ex.: "1s,5s,30s").
// Vazia: usa o padrão do consumidor. Cada item é uma nova tentativa.
// defeitos lê os modos de canal com defeito. Vazio ou ausente = desligado.
func defeitos() (lento time.Duration, duplica bool, err error) {
	if v := os.Getenv("LENTO"); v != "" {
		if lento, err = time.ParseDuration(v); err != nil || lento < 0 {
			return 0, false, fmt.Errorf("LENTO inválida (%q): use uma duração como 2s", v)
		}
	}
	if v := os.Getenv("DUPLICA"); v != "" {
		if duplica, err = strconv.ParseBool(v); err != nil {
			return 0, false, fmt.Errorf("DUPLICA inválida (%q): use true ou false", v)
		}
	}
	return lento, duplica, nil
}

func esperas() ([]time.Duration, error) {
	bruto := os.Getenv("ESPERAS")
	if bruto == "" {
		return nil, nil
	}
	var res []time.Duration
	for _, p := range strings.Split(bruto, ",") {
		d, err := time.ParseDuration(strings.TrimSpace(p))
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("ESPERAS inválida (%q): use durações positivas como 1s,5s,30s", p)
		}
		res = append(res, d)
	}
	return res, nil
}

func executar() error {
	mqURL, redisURL := os.Getenv("RABBITMQ_URL"), os.Getenv("REDIS_URL")
	if mqURL == "" || redisURL == "" {
		return errors.New("RABBITMQ_URL e REDIS_URL são obrigatórias")
	}
	canal := padrao("CANAL", "canal-a")
	esp, err := esperas()
	if err != nil {
		return err
	}

	lento, duplica, err := defeitos()
	if err != nil {
		return err
	}

	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		return err
	}
	estado.AjustarTimeouts(opt)
	rdb := redis.NewClient(opt)
	defer rdb.Close()

	ctx, parar := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer parar()

	sd := &saude.Saude{Redis: func(c context.Context) error { return rdb.Ping(c).Err() }}
	sd.Servir(ctx, padrao("SAUDE_ADDR", ":8080"))

	err = consumidor.Rodar(ctx, consumidor.Config{
		URL:             mqURL,
		Fila:            canal,
		ChaveRoteamento: padrao("CHAVE", "saldo_alterado"),
		Consumindo:      sd.MarcarConsumindo,
		Esperas:         esp,
		Lento:           lento,
		Duplica:         duplica,
	}, estado.NovoRedis(rdb, canal))
	if errors.Is(err, context.Canceled) {
		slog.Info("desligando")
		return nil
	}
	return err
}
