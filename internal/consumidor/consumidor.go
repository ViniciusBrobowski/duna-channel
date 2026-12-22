// Package consumidor lê os avisos de saldo do RabbitMQ e os aplica no estado do canal.
//
// Regras de ack:
//   - aplicado ou ignorado (repetido/antigo): ack. Não é erro, a mensagem foi tratada.
//   - aviso inválido ("mensagem envenenada", nunca vai funcionar): nack SEM devolver
//     à fila; ela cai na fila de mensagens mortas "<fila>.mortas" para investigação.
//   - erro passageiro (ex.: Redis fora): nack devolvendo à fila, depois de uma pausa.
package consumidor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Exchange é a mesma declarada pelo worker do outbox no hub.
const Exchange = "estoque"

// Aplicador guarda o saldo; devolve true se aplicou e false se ignorou.
type Aplicador interface {
	Aplicar(ctx context.Context, produtoID, disponivel, versao int64) (bool, error)
}

type Config struct {
	URL             string
	Fila            string // fila deste canal
	ChaveRoteamento string // ex.: "saldo_alterado"
	Prefetch        int    // quantas mensagens o broker entrega sem ack
	PausaDeErro     time.Duration
	Consumindo      func() // opcional: chamado quando começa a consumir (readiness)
}

func (c Config) comPadroes() Config {
	if c.Prefetch <= 0 {
		c.Prefetch = 10
	}
	if c.PausaDeErro <= 0 {
		c.PausaDeErro = time.Second
	}
	return c
}

// ErrAvisoInvalido indica uma mensagem que nunca vai ser processável.
var ErrAvisoInvalido = errors.New("aviso inválido")

type aviso struct {
	ProdutoID  int64 `json:"produto_id"`
	Disponivel int64 `json:"disponivel"`
	Versao     int64 `json:"versao"`
}

func decodificar(corpo []byte) (aviso, error) {
	var a aviso
	if err := json.Unmarshal(corpo, &a); err != nil {
		return aviso{}, fmt.Errorf("%w: %v", ErrAvisoInvalido, err)
	}
	if a.ProdutoID <= 0 || a.Disponivel < 0 || a.Versao <= 0 {
		return aviso{}, fmt.Errorf("%w: campos fora do esperado (%+v)", ErrAvisoInvalido, a)
	}
	return a, nil
}

// Rodar declara a topologia e consome até o contexto terminar ou a conexão cair.
func Rodar(ctx context.Context, cfg Config, ap Aplicador) error {
	cfg = cfg.comPadroes()

	conn, err := amqp.Dial(cfg.URL)
	if err != nil {
		return fmt.Errorf("conectar ao rabbitmq: %w", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := declarar(ch, cfg); err != nil {
		return err
	}
	// Prefetch: sem isso o broker despejaria a fila inteira neste consumidor.
	if err := ch.Qos(cfg.Prefetch, 0, false); err != nil {
		return err
	}
	// autoAck=false: nós damos o ack, depois de processar.
	entregas, err := ch.Consume(cfg.Fila, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	fechou := conn.NotifyClose(make(chan *amqp.Error, 1))
	slog.Info("canal no ar", "fila", cfg.Fila)
	if cfg.Consumindo != nil {
		cfg.Consumindo()
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e := <-fechou:
			return fmt.Errorf("conexão com o rabbitmq encerrada: %v", e)
		case d, ok := <-entregas:
			if !ok {
				return errors.New("canal de entregas fechado")
			}
			tratar(ctx, cfg, ap, d)
		}
	}
}

// declarar cria exchange, fila de mortas, fila principal e a ligação. Tudo
// durável (sobrevive a reinício do broker) e idempotente (pode rodar de novo).
func declarar(ch *amqp.Channel, cfg Config) error {
	if err := ch.ExchangeDeclare(Exchange, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	mortas := cfg.Fila + ".mortas"
	if _, err := ch.QueueDeclare(mortas, true, false, false, false, nil); err != nil {
		return err
	}
	// Mensagem rejeitada sem requeue vai, pela exchange padrão (""), para a fila de mortas.
	_, err := ch.QueueDeclare(cfg.Fila, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": mortas,
	})
	if err != nil {
		return err
	}
	return ch.QueueBind(cfg.Fila, cfg.ChaveRoteamento, Exchange, false, nil)
}

func tratar(ctx context.Context, cfg Config, ap Aplicador, d amqp.Delivery) {
	av, err := decodificar(d.Body)
	if err != nil {
		slog.Warn("aviso inválido, enviando para a fila de mortas", "message_id", d.MessageId, "erro", err)
		_ = d.Nack(false, false) // requeue=false: vai para "<fila>.mortas"
		return
	}
	aplicado, err := ap.Aplicar(ctx, av.ProdutoID, av.Disponivel, av.Versao)
	if err != nil {
		slog.Error("falha passageira ao aplicar, devolvendo à fila", "message_id", d.MessageId, "erro", err)
		time.Sleep(cfg.PausaDeErro) // evita um laço rápido enquanto o Redis está fora
		_ = d.Nack(false, true)     // requeue=true: tenta de novo
		return
	}
	if aplicado {
		slog.Info("saldo aplicado", "produto_id", av.ProdutoID, "disponivel", av.Disponivel, "versao", av.Versao, "message_id", d.MessageId)
	} else {
		slog.Info("ignorado (repetido ou antigo)", "produto_id", av.ProdutoID, "versao", av.Versao, "message_id", d.MessageId)
	}
	_ = d.Ack(false)
}
