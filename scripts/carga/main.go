// Comando carga: gera tráfego contínuo de avisos de saldo, com uma rajada de tempos em tempos.
// Simula o hub (ou um canal) sob pico, como uma virada de Black Friday.
//
//	RABBITMQ_URL=amqp://user:senha@localhost:5672/ go run ./scripts/carga \
//	    -taxa 5 -rajada 300 -cada 60s -duracao 10m
//
// Cada aviso é de um produto e de uma versão maior que a anterior, então o canal aplica todos
// (nenhum cai como "repetido ou antigo"). Se a conexão cair, reconecta e segue.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type gerador struct {
	url        string
	chave      string
	produtos   int
	versoes    []int64 // versão atual por produto; só a goroutine de envio mexe
	n          int64   // contador de avisos: escolhe o produto e o saldo, sem aleatoriedade
	enviadas   atomic.Int64
	erros      atomic.Int64
	ultimoErro atomic.Value // string; mostrado no relatório, para o erro não passar em silêncio
	conn       *amqp.Connection
	ch         *amqp.Channel
}

func (g *gerador) conectar() error {
	conn, err := amqp.Dial(g.url)
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return err
	}
	if err := ch.ExchangeDeclare("estoque", "topic", true, false, false, false, nil); err != nil {
		conn.Close()
		return err
	}
	g.conn, g.ch = conn, ch
	return nil
}

func (g *gerador) enviar(ctx context.Context) {
	g.n++
	p := int(g.n % int64(g.produtos)) // percorre os produtos em rodízio
	g.versoes[p]++
	corpo := fmt.Sprintf(`{"produto_id":%d,"disponivel":%d,"versao":%d}`, 1000+p, g.n%500, g.versoes[p])
	if g.ch == nil || g.ch.IsClosed() {
		if err := g.conectar(); err != nil {
			g.erros.Add(1)
			g.ultimoErro.Store("conectar: " + err.Error())
			time.Sleep(time.Second)
			return
		}
		log.Println("conectado ao RabbitMQ")
	}
	err := g.ch.PublishWithContext(ctx, "estoque", g.chave, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    fmt.Sprintf("carga-%d-%d", time.Now().UnixNano(), g.n),
		Body:         []byte(corpo),
	})
	if err != nil {
		g.erros.Add(1)
		g.ultimoErro.Store("publicar: " + err.Error())
		return
	}
	g.enviadas.Add(1)
}

func main() {
	taxa := flag.Float64("taxa", 5, "avisos por segundo, de forma contínua")
	rajada := flag.Int("rajada", 300, "avisos em cada rajada, enviados o mais rápido possível")
	cada := flag.Duration("cada", 60*time.Second, "intervalo entre rajadas (0 = sem rajadas)")
	duracao := flag.Duration("duracao", 0, "duração total (0 = até Ctrl+C)")
	produtos := flag.Int("produtos", 500, "quantos produtos diferentes")
	chave := flag.String("chave", "saldo_alterado", "routing key")
	flag.Parse()

	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		log.Fatal("RABBITMQ_URL é obrigatória")
	}
	if *taxa <= 0 || *produtos <= 0 || *rajada < 0 {
		log.Fatal("taxa, produtos e rajada precisam ser positivos")
	}

	ctx, parar := signal.NotifyContext(context.Background(), os.Interrupt)
	defer parar()
	if *duracao > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duracao)
		defer cancel()
	}

	g := &gerador{url: url, chave: *chave, produtos: *produtos, versoes: make([]int64, *produtos)}
	// Versões começam em "agora", para uma nova execução nunca repetir versões da anterior.
	base := time.Now().Unix()
	for i := range g.versoes {
		g.versoes[i] = base
	}

	contínuo := time.NewTicker(time.Duration(float64(time.Second) / *taxa))
	defer contínuo.Stop()
	var rajadas <-chan time.Time
	if *cada > 0 && *rajada > 0 {
		t := time.NewTicker(*cada)
		defer t.Stop()
		rajadas = t.C
	}
	relatorio := time.NewTicker(5 * time.Second)
	defer relatorio.Stop()

	log.Printf("carga: %.1f avisos/s contínuos; rajada de %d a cada %s", *taxa, *rajada, *cada)
	inicio, ultimo := time.Now(), int64(0)
	for {
		select {
		case <-ctx.Done():
			log.Printf("fim: %d enviados, %d erros, em %s", g.enviadas.Load(), g.erros.Load(), time.Since(inicio).Round(time.Second))
			if g.conn != nil {
				g.conn.Close()
			}
			return
		case <-contínuo.C:
			g.enviar(ctx)
		case <-rajadas:
			log.Printf("RAJADA: %d avisos", *rajada)
			t0 := time.Now()
			for i := 0; i < *rajada && ctx.Err() == nil; i++ {
				g.enviar(ctx)
			}
			log.Printf("rajada enviada em %s", time.Since(t0).Round(time.Millisecond))
		case <-relatorio.C:
			total := g.enviadas.Load()
			log.Printf("enviados=%d (+%d em 5s) erros=%d", total, total-ultimo, g.erros.Load())
			if e, ok := g.ultimoErro.Load().(string); ok {
				log.Printf("último erro: %s", e)
			}
			ultimo = total
		}
	}
}
