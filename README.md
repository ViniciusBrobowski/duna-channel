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
| Falha passageira (ex.: Redis fora) | `nack` devolvendo à fila, depois de uma pausa |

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
Consumidor idempotente com Redis. Ainda faltam: retry com espera crescente e os
modos "lento" e "que duplica".

## Regras do repositório
- Todas as GitHub Actions fixadas por hash de commit (verificado no CI).
- Nenhum segredo no repositório (gitleaks no CI e push protection).
- Mudanças entram por Pull Request, com os checks obrigatórios verdes.
