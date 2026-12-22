// Comando publicar: publica um aviso de saldo na exchange "estoque", como o
// worker do outbox do hub faria. Serve para testar o canal à mão.
//
//	RABBITMQ_URL=amqp://user:senha@localhost:5672/ go run ./scripts/publicar -produto 1 -disponivel 8 -versao 3
//	go run ./scripts/publicar -corpo '{quebrado'   # aviso inválido, vai para a fila de mortas
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	produto := flag.Int64("produto", 1, "id do produto")
	disponivel := flag.Int64("disponivel", 0, "saldo absoluto disponível")
	versao := flag.Int64("versao", 1, "versão do saldo (crescente)")
	chave := flag.String("chave", "saldo_alterado", "routing key")
	corpo := flag.String("corpo", "", "corpo bruto; se informado, ignora produto, disponivel e versao")
	flag.Parse()

	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		log.Fatal("RABBITMQ_URL é obrigatória")
	}
	body := *corpo
	if body == "" {
		body = fmt.Sprintf(`{"produto_id":%d,"disponivel":%d,"versao":%d}`, *produto, *disponivel, *versao)
	}

	conn, err := amqp.Dial(url)
	if err != nil {
		log.Fatalf("conectar: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	// Mesma declaração do consumidor: idempotente, não conflita.
	if err := ch.ExchangeDeclare("estoque", "topic", true, false, false, false, nil); err != nil {
		log.Fatalf("exchange: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = ch.PublishWithContext(ctx, "estoque", *chave, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    fmt.Sprintf("teste-%d", time.Now().UnixNano()),
		Body:         []byte(body),
	})
	if err != nil {
		log.Fatalf("publicar: %v", err)
	}
	fmt.Println("publicado:", body)
}
