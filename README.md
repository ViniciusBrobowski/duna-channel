# duna-channel

Canal simulado do **Duna Cloud**: consome as mudanças de saldo publicadas no
RabbitMQ pelo worker do outbox (repositório `devops-bob`) e se comporta como um
marketplace. Serviço separado, com repositório e pipeline próprios.

## Responsabilidades
- Consumir a fila do canal e dar `ack` só depois de processar.
- **Idempotência (I3):** ignorar mensagens repetidas, identificadas pelo `message_id`.
- Retry com espera crescente e fila de mensagens mortas.
- Comportamentos de teste configuráveis: canal lento e canal que duplica entregas.

## Como funciona
Cada aviso do hub traz o saldo **absoluto** e uma **versão** crescente
(`{"produto_id":1,"disponivel":8,"versao":3}`). O canal guarda `{disponivel, versao}`
por produto no Redis e só aplica se a versão for maior. Repetidas e mensagens fora
de ordem são ignoradas, e o estado final é sempre o da maior versão. A conferência e a
gravação rodam num script atômico dentro do Redis.

| Situação | O que o canal faz |
|---|---|
| Aviso aplicado ou ignorado (repetido/antigo) | `ack` |
| Aviso inválido (JSON quebrado, campos fora do esperado) | `nack` sem devolver: vai para `<fila>.mortas` |
| Falha passageira (ex.: Redis fora) | reenvia para `<fila>.espera.<n>` (TTL crescente) e dá `ack` na original; a fila de espera a devolve sozinha |
| Falha passageira que esgotou as esperas | `nack` sem devolver: vai para `<fila>.mortas` |

### Retry com espera crescente
Cada falha passageira manda a mensagem para a próxima fila de espera
(`<fila>.espera.0`, `.1`, `.2`), com o contador no header `x-tentativa`. Por padrão as
esperas são 1s, 5s e 30s (3 retries, 4 tentativas no total); mude com `ESPERAS="2s,10s"`.
O consumidor não bloqueia enquanto espera. Reenviar e dar `ack` não é atômico, então uma
queda no meio pode duplicar a mensagem, o que a idempotência (versão maior vence) absorve.
O TTL é argumento da fila: mudar `ESPERAS` com as filas já criadas dá `PRECONDITION_FAILED`;
apague as filas `<fila>.espera.*` antes.

## Rodar localmente
O RabbitMQ vem do `docker-compose` do repositório `devops-bob`; o Redis, deste:
```bash
docker compose up -d
RABBITMQ_URL=amqp://guest:guest@localhost:5672/ REDIS_URL=redis://localhost:6379/0 go run ./cmd/channel
```
Testes (precisam dos dois serviços no ar):
```bash
RABBITMQ_URL=amqp://guest:guest@localhost:5672/ REDIS_URL=redis://localhost:6379/0 go test ./... -p 1
```

## Estado
Consumidor idempotente com Redis, retry com espera crescente, fila de mortas e os dois
modos de canal com defeito (lento e que duplica). Veja a seção abaixo.

## Canal com defeito (modos de teste)
Para testar o hub contra um canal que se comporta mal. Ambos vêm desligados.

| Variável | Chart | O que faz | O que mostra |
|---|---|---|---|
| `LENTO=2s` | `lento: "2s"` | espera esse tempo antes de processar cada mensagem | a fila cresce no RabbitMQ (o prefetch limita as em andamento); o saldo do canal fica atrasado |
| `DUPLICA=true` | `duplica: true` | depois de processar, entrega a mesma mensagem (mesmo `message_id`) uma segunda vez | a idempotência por versão ignora a cópia (log `ignorado (repetido ou antigo)`) |

A cópia leva o header `x-duplicata` e **não é duplicada de novo**, então não há laço (um teste
de mutação confirmou: sem essa trava o aplicador foi chamado 264 vezes em 0,7s). Se o
desligamento chegar no meio da espera do modo lento, a mensagem é devolvida à fila.

## Regras do repositório
- Todas as GitHub Actions fixadas por hash de commit (verificado no CI).
- Nenhum segredo no repositório (gitleaks no CI e push protection).
- Mudanças entram por Pull Request, com os checks obrigatórios verdes.
