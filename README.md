# duna-channel

Canal simulado do **Duna Cloud**: consome as mudanças de saldo publicadas no
RabbitMQ pelo worker do outbox (repositório `devops-bob`) e se comporta como um
marketplace. Serviço separado, com repositório e pipeline próprios.

## Responsabilidades
- Consumir a fila do canal e dar `ack` só depois de processar.
- **Idempotência (I3):** ignorar mensagens repetidas, identificadas pelo `message_id`.
- Retry com espera crescente e fila de mensagens mortas.
- Comportamentos de teste configuráveis: canal lento e canal que duplica entregas.

## Estado
Esqueleto do repositório e do CI. O consumidor ainda será escrito.

## Regras do repositório
- Todas as GitHub Actions fixadas por hash de commit (verificado no CI).
- Nenhum segredo no repositório (gitleaks no CI e push protection).
- Mudanças entram por Pull Request, com os checks obrigatórios verdes.
