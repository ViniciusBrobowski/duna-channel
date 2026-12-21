# Imagem do duna-channel. Multi-stage e multi-arch (amd64 e arm64).
#
# O estágio de build roda sempre na arquitetura de quem está construindo
# (BUILDPLATFORM) e compila para o destino (TARGETARCH) com o cross-compiler do
# Go. Assim o arm64 não precisa de emulação (QEMU), que é lenta.
#
# Imagens base fixadas por digest (regra do repositório). Para atualizar:
#   docker buildx imagetools inspect <imagem:tag>

FROM --platform=$BUILDPLATFORM golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
WORKDIR /src

# Dependências primeiro: esta camada só é refeita quando go.mod/go.sum mudam.
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

# CGO desligado: binário estático, sem depender de libc na imagem final.
# -trimpath e -s -w: sem caminhos da máquina de build e sem símbolos de debug.
ARG TARGETOS=linux
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/channel ./cmd/channel

# Imagem final: só o binário. Sem shell, sem gerenciador de pacotes, usuário
# não-root (uid 65532). Contém os certificados de CA, úteis para TLS no futuro.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/channel /channel
USER 65532:65532
ENTRYPOINT ["/channel"]
