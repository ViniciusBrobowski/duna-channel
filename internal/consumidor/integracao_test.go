package consumidor_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"

	"github.com/ViniciusBrobowski/duna-channel/internal/consumidor"
	"github.com/ViniciusBrobowski/duna-channel/internal/estado"
)

// Testes de integração: precisam de RabbitMQ (RABBITMQ_URL) e Redis (REDIS_URL).
// Cada teste usa uma fila e um canal com nome único, então não se atrapalham.

type ambiente struct {
	mq    string
	fila  string
	est   *estado.Redis
	canal *amqp.Channel
}

func novoAmbiente(t *testing.T) *ambiente {
	t.Helper()
	mq, rurl := os.Getenv("RABBITMQ_URL"), os.Getenv("REDIS_URL")
	if mq == "" || rurl == "" {
		t.Skip("RABBITMQ_URL e REDIS_URL não definidas; pulando teste de integração")
	}
	opt, err := redis.ParseURL(rurl)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opt)
	t.Cleanup(func() { rdb.Close() })

	fila := fmt.Sprintf("teste-%d", rand.Int64())
	conn, err := amqp.Dial(mq)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ch.QueueDelete(fila, false, false, false)
		ch.QueueDelete(fila+".mortas", false, false, false)
		for i := 0; i < 3; i++ {
			ch.QueueDelete(fmt.Sprintf("%s.espera.%d", fila, i), false, false, false)
		}
		conn.Close()
	})
	return &ambiente{mq: mq, fila: fila, est: estado.NovoRedis(rdb, fila), canal: ch}
}

// iniciar sobe o consumidor e espera a fila existir (ele a declara ao iniciar).
func (a *ambiente) iniciar(t *testing.T) {
	t.Helper()
	a.iniciarCom(t, a.est)
}

// esperasDeTeste: curtas, para os testes de retry não demorarem.
var esperasDeTeste = []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond}

func (a *ambiente) iniciarCom(t *testing.T, ap consumidor.Aplicador) {
	t.Helper()
	a.iniciarConfig(t, ap, nil)
}

// iniciarConfig é como iniciarCom, mas deixa o teste ajustar a Config (modos de defeito).
func (a *ambiente) iniciarConfig(t *testing.T, ap consumidor.Aplicador, ajustar func(*consumidor.Config)) {
	t.Helper()
	ctx, cancelar := context.WithCancel(context.Background())
	feito := make(chan struct{})
	go func() {
		defer close(feito)
		cfg := consumidor.Config{
			URL: a.mq, Fila: a.fila, ChaveRoteamento: a.fila, PausaDeErro: 100 * time.Millisecond,
			Esperas: esperasDeTeste,
		}
		if ajustar != nil {
			ajustar(&cfg)
		}
		consumidor.Rodar(ctx, cfg, ap)
	}()
	t.Cleanup(func() { cancelar(); <-feito })

	limite := time.Now().Add(5 * time.Second)
	for time.Now().Before(limite) {
		// declare passivo: só confere se existe; usa um canal próprio porque erro fecha o canal
		conn, err := amqp.Dial(a.mq)
		if err == nil {
			ch, _ := conn.Channel()
			_, err = ch.QueueDeclarePassive(a.fila, true, false, false, false, nil)
			conn.Close()
			if err == nil {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("o consumidor não declarou a fila a tempo")
}

// publicar manda um aviso como o worker do hub faria. A routing key é única por
// teste (o nome da fila), para não sujar outras filas ligadas à mesma exchange.
func (a *ambiente) publicar(t *testing.T, corpo string) {
	t.Helper()
	err := a.canal.PublishWithContext(context.Background(), consumidor.Exchange, a.fila, false, false,
		amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: []byte(corpo)})
	if err != nil {
		t.Fatal(err)
	}
}

func aviso(produto, disponivel, versao int64) string {
	return fmt.Sprintf(`{"produto_id":%d,"disponivel":%d,"versao":%d}`, produto, disponivel, versao)
}

// esperarVersao espera até o canal guardar a versão esperada (ou falha).
func (a *ambiente) esperarVersao(t *testing.T, produto, versao, disponivel int64) {
	t.Helper()
	limite := time.Now().Add(5 * time.Second)
	var s estado.Saldo
	for time.Now().Before(limite) {
		s, _, _ = a.est.Ler(context.Background(), produto)
		if s.Versao == versao && s.Disponivel == disponivel {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("estado = %+v; esperava versao %d e disponivel %d", s, versao, disponivel)
}

func TestConsumidor_AplicaIgnoraRepetidaEAntiga(t *testing.T) {
	a := novoAmbiente(t)
	a.iniciar(t)

	a.publicar(t, aviso(1, 8, 5))
	a.esperarVersao(t, 1, 5, 8)

	a.publicar(t, aviso(1, 8, 5))   // repetida
	a.publicar(t, aviso(1, 999, 3)) // antiga, com saldo diferente
	a.publicar(t, aviso(1, 7, 6))   // nova
	a.esperarVersao(t, 1, 6, 7)

	// Depois de tudo, a fila principal tem de estar vazia: tudo recebeu ack.
	time.Sleep(300 * time.Millisecond)
	q, err := a.canal.QueueDeclarePassive(a.fila, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if q.Messages != 0 {
		t.Errorf("fila principal com %d mensagens; esperava 0", q.Messages)
	}
}

func TestConsumidor_AvisoInvalidoVaiParaMortasEOConsumidorSegue(t *testing.T) {
	a := novoAmbiente(t)
	a.iniciar(t)

	a.publicar(t, `isso não é json`)
	a.publicar(t, aviso(2, 4, 1)) // depois dela, uma válida: o consumidor não pode travar

	a.esperarVersao(t, 2, 1, 4)

	limite := time.Now().Add(5 * time.Second)
	for time.Now().Before(limite) {
		m, ok, err := a.canal.Get(a.fila+".mortas", true)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			if string(m.Body) != "isso não é json" {
				t.Errorf("corpo na fila de mortas = %q", m.Body)
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("a mensagem inválida não chegou à fila de mortas")
}

// falhando simula um Redis instável: falha as primeiras "falhas" chamadas (ou
// todas, se falhas < 0) e depois delega ao aplicador real.
type falhando struct {
	real     consumidor.Aplicador
	falhas   int32
	chamadas atomic.Int32
}

func (f *falhando) Aplicar(ctx context.Context, produtoID, disponivel, versao int64) (bool, error) {
	n := f.chamadas.Add(1)
	if f.falhas < 0 || n <= f.falhas {
		return false, errors.New("redis fora (simulado)")
	}
	return f.real.Aplicar(ctx, produtoID, disponivel, versao)
}

func TestConsumidor_RetryComEsperaAteDarCerto(t *testing.T) {
	a := novoAmbiente(t)
	ap := &falhando{real: a.est, falhas: 2}
	a.iniciarCom(t, ap)

	a.publicar(t, aviso(3, 5, 1))
	a.esperarVersao(t, 3, 1, 5) // aplicou na 3ª tentativa

	if n := ap.chamadas.Load(); n != 3 {
		t.Errorf("tentativas = %d; esperava 3 (2 falhas + 1 sucesso)", n)
	}
	// Nada ficou nas mortas.
	time.Sleep(300 * time.Millisecond)
	q, err := a.canal.QueueDeclarePassive(a.fila+".mortas", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if q.Messages != 0 {
		t.Errorf("mortas com %d mensagens; esperava 0", q.Messages)
	}
}

func TestConsumidor_TentativasEsgotadasVaoParaMortas(t *testing.T) {
	a := novoAmbiente(t)
	ap := &falhando{real: a.est, falhas: -1} // sempre falha
	a.iniciarCom(t, ap)

	a.publicar(t, aviso(4, 1, 1))

	limite := time.Now().Add(5 * time.Second)
	for time.Now().Before(limite) {
		m, ok, err := a.canal.Get(a.fila+".mortas", true)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			// 1 tentativa inicial + 3 retries (len(esperasDeTeste)).
			if n := ap.chamadas.Load(); n != 4 {
				t.Errorf("tentativas = %d; esperava 4", n)
			}
			if string(m.Body) != aviso(4, 1, 1) {
				t.Errorf("corpo nas mortas = %q", m.Body)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("a mensagem não chegou à fila de mortas depois de esgotar as tentativas")
}

// registrador anota cada chamada ao aplicador real: quando chegou e se aplicou ou ignorou.
type registrador struct {
	real     consumidor.Aplicador
	mu       sync.Mutex
	chamadas []chamada
}

type chamada struct {
	quando   time.Time
	aplicado bool
}

func (r *registrador) Aplicar(ctx context.Context, produtoID, disponivel, versao int64) (bool, error) {
	aplicado, err := r.real.Aplicar(ctx, produtoID, disponivel, versao)
	r.mu.Lock()
	r.chamadas = append(r.chamadas, chamada{time.Now(), aplicado})
	r.mu.Unlock()
	return aplicado, err
}

func (r *registrador) copia() []chamada {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]chamada(nil), r.chamadas...)
}

func TestConsumidor_DuplicaEntregaUmaVezSoEAIdempotenciaAbsorve(t *testing.T) {
	a := novoAmbiente(t)
	rec := &registrador{real: a.est}
	a.iniciarConfig(t, rec, func(c *consumidor.Config) { c.Duplica = true })

	a.publicar(t, aviso(1, 8, 5))

	// Uma mensagem publicada chega duas vezes: a original e a cópia.
	limite := time.Now().Add(5 * time.Second)
	for time.Now().Before(limite) && len(rec.copia()) < 2 {
		time.Sleep(50 * time.Millisecond)
	}
	// E para por aí: a cópia não é duplicada de novo (sem laço).
	time.Sleep(500 * time.Millisecond)
	c := rec.copia()
	if len(c) != 2 {
		t.Fatalf("o aplicador foi chamado %d vezes; esperava exatamente 2 (original e cópia)", len(c))
	}
	if !c[0].aplicado || c[1].aplicado {
		t.Errorf("aplicado = %v e %v; esperava true (original) e false (cópia ignorada)", c[0].aplicado, c[1].aplicado)
	}
	a.esperarVersao(t, 1, 5, 8)

	q, err := a.canal.QueueDeclarePassive(a.fila, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if q.Messages != 0 {
		t.Errorf("fila principal com %d mensagens; esperava 0", q.Messages)
	}
}

func TestConsumidor_LentoEsperaAntesDeProcessar(t *testing.T) {
	const lento = 400 * time.Millisecond
	a := novoAmbiente(t)
	rec := &registrador{real: a.est}
	a.iniciarConfig(t, rec, func(c *consumidor.Config) { c.Lento = lento })

	inicio := time.Now()
	a.publicar(t, aviso(3, 2, 1))
	a.esperarVersao(t, 3, 1, 2)

	c := rec.copia()
	if len(c) != 1 {
		t.Fatalf("o aplicador foi chamado %d vezes; esperava 1", len(c))
	}
	if demora := c[0].quando.Sub(inicio); demora < lento {
		t.Errorf("processou após %v; esperava ao menos %v de espera", demora, lento)
	}
}
