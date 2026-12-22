// Package consumidor lê os avisos de saldo do RabbitMQ e os aplica no estado do canal.
//
// Regras de ack:
//   - aplicado ou ignorado (repetido/antigo): ack. Não é erro, a mensagem foi tratada.
//   - aviso inválido ("mensagem envenenada", nunca vai funcionar): nack SEM devolver
//     à fila; ela cai na fila de mensagens mortas "<fila>.mortas" para investigação.
//   - erro passageiro (ex.: Redis fora): retry com espera crescente. A mensagem é
//     reenviada para "<fila>.espera.<n>" (fila com TTL que a devolve sozinha à fila
//     principal) com o contador no header x-tentativa, e a original recebe ack.
//     Esgotadas as esperas, nack sem devolver: vai para "<fila>.mortas".
//
// Reenviar e dar ack não é atômico: se o processo cair entre os dois, a mensagem
// duplica. Não faz mal, porque aplicar é idempotente (versão maior vence).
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
	// Esperas é a espera antes de cada nova tentativa (uma fila por item). O número
	// de itens é o número de retries; depois disso a mensagem vai para as mortas.
	// ATENÇÃO: o TTL é argumento da fila. Mudar os valores com as filas já criadas
	// no broker dá PRECONDITION_FAILED: apague as filas "<fila>.espera.*" antes.
	Esperas []time.Duration
}

// EsperasPadrao: 1s, 5s e 30s (3 retries, 4 tentativas no total).
var EsperasPadrao = []time.Duration{time.Second, 5 * time.Second, 30 * time.Second}

const headerTentativa = "x-tentativa"

func nomeEspera(fila string, n int) string { return fmt.Sprintf("%s.espera.%d", fila, n) }

func (c Config) comPadroes() Config {
	if c.Prefetch <= 0 {
		c.Prefetch = 10
	}
	if c.PausaDeErro <= 0 {
		c.PausaDeErro = time.Second
	}
	if len(c.Esperas) == 0 {
		c.Esperas = EsperasPadrao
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
	// Confirmação de publicação: só damos ack na original depois que o broker
	// confirmou o recebimento da cópia na fila de espera.
	if err := ch.Confirm(false); err != nil {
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
			tratar(ctx, cfg, ch, ap, d)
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
	// Filas de espera: sem consumidor. Quando o TTL vence, a mensagem é rejeitada
	// pelo próprio broker e vai, pela exchange padrão, de volta à fila principal.
	for i, espera := range cfg.Esperas {
		_, err := ch.QueueDeclare(nomeEspera(cfg.Fila, i), true, false, false, false, amqp.Table{
			"x-message-ttl":             espera.Milliseconds(),
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": cfg.Fila,
		})
		if err != nil {
			return err
		}
	}
	return ch.QueueBind(cfg.Fila, cfg.ChaveRoteamento, Exchange, false, nil)
}

// tentativa lê quantas vezes a mensagem já foi reenviada (0 na primeira entrega).
func tentativa(d amqp.Delivery) int {
	switch v := d.Headers[headerTentativa].(type) {
	case int32:
		return int(v)
	case int64:
		return int(v)
	case int:
		return v
	}
	return 0
}

// reagendar copia a mensagem para a próxima fila de espera e só volta quando o
// broker confirmou o recebimento.
func reagendar(ctx context.Context, cfg Config, ch *amqp.Channel, d amqp.Delivery, proxima int) error {
	conf, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", nomeEspera(cfg.Fila, proxima-1), false, false, amqp.Publishing{
		ContentType:  d.ContentType,
		DeliveryMode: amqp.Persistent,
		MessageId:    d.MessageId,
		Headers:      amqp.Table{headerTentativa: int32(proxima)},
		Body:         d.Body,
	})
	if err != nil {
		return err
	}
	ok, err := conf.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("o broker não confirmou a mensagem na fila de espera")
	}
	return nil
}

func tratar(ctx context.Context, cfg Config, ch *amqp.Channel, ap Aplicador, d amqp.Delivery) {
	av, err := decodificar(d.Body)
	if err != nil {
		slog.Warn("aviso inválido, enviando para a fila de mortas", "message_id", d.MessageId, "erro", err)
		_ = d.Nack(false, false) // requeue=false: vai para "<fila>.mortas"
		return
	}
	aplicado, err := ap.Aplicar(ctx, av.ProdutoID, av.Disponivel, av.Versao)
	if err != nil {
		atual := tentativa(d)
		if atual >= len(cfg.Esperas) {
			slog.Error("tentativas esgotadas, enviando para a fila de mortas", "message_id", d.MessageId, "tentativas", atual+1, "erro", err)
			_ = d.Nack(false, false) // requeue=false: vai para "<fila>.mortas"
			return
		}
		slog.Warn("falha passageira, tentando de novo depois da espera", "message_id", d.MessageId,
			"tentativa", atual+1, "espera", cfg.Esperas[atual], "erro", err)
		if rerr := reagendar(ctx, cfg, ch, d, atual+1); rerr != nil {
			// Não conseguimos nem reagendar (broker com problema): devolve à fila,
			// depois de uma pausa para não girar rápido.
			slog.Error("falha ao reagendar, devolvendo à fila", "message_id", d.MessageId, "erro", rerr)
			time.Sleep(cfg.PausaDeErro)
			_ = d.Nack(false, true)
			return
		}
		_ = d.Ack(false) // a cópia já está na fila de espera
		return
	}
	if aplicado {
		slog.Info("saldo aplicado", "produto_id", av.ProdutoID, "disponivel", av.Disponivel, "versao", av.Versao, "message_id", d.MessageId)
	} else {
		slog.Info("ignorado (repetido ou antigo)", "produto_id", av.ProdutoID, "versao", av.Versao, "message_id", d.MessageId)
	}
	_ = d.Ack(false)
}
