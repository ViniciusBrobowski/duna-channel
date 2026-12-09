// Comando channel: canal simulado do Duna Cloud.
//
// Configuração por variáveis de ambiente (nada de segredo no código):
//
//	RABBITMQ_URL  URL AMQP do RabbitMQ (obrigatória)
//	REDIS_URL     URL do Redis (obrigatória)
//	CANAL         nome do canal; vira o nome da fila (padrão "canal-a")
//	CHAVE         routing key a escutar (padrão "saldo_alterado")
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/redis/go-redis/v9"

	"github.com/ViniciusBrobowski/duna-channel/internal/consumidor"
	"github.com/ViniciusBrobowski/duna-channel/internal/estado"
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

func executar() error {
	mqURL, redisURL := os.Getenv("RABBITMQ_URL"), os.Getenv("REDIS_URL")
	if mqURL == "" || redisURL == "" {
		return errors.New("RABBITMQ_URL e REDIS_URL são obrigatórias")
	}
	canal := padrao("CANAL", "canal-a")

	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		return err
	}
	rdb := redis.NewClient(opt)
	defer rdb.Close()

	ctx, parar := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer parar()

	err = consumidor.Rodar(ctx, consumidor.Config{
		URL:             mqURL,
		Fila:            canal,
		ChaveRoteamento: padrao("CHAVE", "saldo_alterado"),
	}, estado.NovoRedis(rdb, canal))
	if errors.Is(err, context.Canceled) {
		slog.Info("desligando")
		return nil
	}
	return err
}
