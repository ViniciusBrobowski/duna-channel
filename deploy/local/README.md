# Ambiente local (Kubernetes do Docker Desktop)

Sobe do zero o que o canal precisa: namespace, Secret, Redis e RabbitMQ.
Serve também para recriar o cluster sem perder o passo a passo. Rodar da raiz
do repositório, num shell com `openssl` (Git Bash).

## 1. Repositório de charts
```bash
helm repo add groundhog2k https://groundhog2k.github.io/helm-charts/
helm repo update
```

## 2. Namespace e Secret do RabbitMQ
A senha é gerada na hora e fica só no cluster. Nada disso vai para o Git.
```bash
kubectl create namespace duna
kubectl -n duna create secret generic rabbitmq-auth \
  --from-literal=user=duna \
  --from-literal=password="$(openssl rand -hex 16)" \
  --from-literal=cookie="$(openssl rand -hex 24)"
```

## 3. Redis e RabbitMQ
```bash
helm install redis groundhog2k/redis -n duna --version 2.5.5 -f deploy/local/redis-values.yaml
helm install rabbitmq groundhog2k/rabbitmq -n duna --version 2.3.11 -f deploy/local/rabbitmq-values.yaml
kubectl -n duna wait --for=condition=Ready pod --all --timeout=240s
```

## 4. O canal
```bash
docker build -t duna-channel:dev .
helm install canal deploy/helm/duna-channel -n duna -f deploy/helm/duna-channel/values-local.yaml --wait
kubectl -n duna logs deploy/canal-duna-channel   # deve mostrar "canal no ar"
```

## Observações
- Sem persistência: se o pod do Redis ou do RabbitMQ reiniciar, o saldo e as
  filas se perdem. Na OCI isso vira `storage.requestedSize`.
- Mudou um valor? Edite o arquivo e rode `helm upgrade`. Não use `--set` solto:
  ele não persiste entre upgrades e deixa o cluster diferente do que está no Git.
- Versões dos charts e digests das imagens: conferir antes de atualizar.

## Gerar carga (rajadas)

`scripts/carga` envia avisos de forma contínua e, de tempos em tempos, uma rajada. Serve para
ver o autoscaling e o pré-aquecimento reagirem (com o port-forward do RabbitMQ aberto e
`RABBITMQ_URL` definida):

```powershell
go run ./scripts/carga -taxa 5 -rajada 300 -cada 60s -duracao 10m
```

`-taxa` é o fluxo contínuo (avisos/s), `-rajada` o tamanho de cada rajada, `-cada` o intervalo
entre rajadas, `-duracao 0` roda até Ctrl+C. Cada aviso tem versão maior que a anterior do
mesmo produto, então o canal aplica todos. Se a conexão cair, o script reconecta.

