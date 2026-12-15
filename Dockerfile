FROM golang:1.26.10-alpine AS build

RUN apk update && apk add --no-cache git build-base libjpeg-turbo-dev libwebp-dev

WORKDIR /build

# Copiar apenas arquivos de dependências primeiro para cachear o download
COPY go.mod go.sum ./

# whatsmeow agora vem do proxy oficial (go.mau.fi/whatsmeow, sem replace local) —
# não há mais submódulo whatsmeow-lib para copiar.
RUN go mod download

# Copiar o restante do código
COPY . .

# Amplia o cache de retry do whatsmeow de 256 para 4096 mensagens por instância
RUN WDIR=$(go list -m -f '{{.Dir}}' go.mau.fi/whatsmeow) && \
    cp -r "$WDIR" /tmp/whatsmeow-patched && \
    chmod -R u+w /tmp/whatsmeow-patched && \
    for f in $(grep -rl "recentMessagesSize" /tmp/whatsmeow-patched); do \
      sed -i -E 's/(recentMessagesSize[[:space:]]*=[[:space:]]*)256([^0-9]|$)/\14096\2/g' "$f"; \
    done && \
    grep -rn "recentMessagesSize" /tmp/whatsmeow-patched && \
    grep -rn "recentMessagesSize" /tmp/whatsmeow-patched | grep -q "4096" && \
    go mod edit -replace go.mau.fi/whatsmeow=/tmp/whatsmeow-patched

ARG VERSION=dev
RUN CGO_ENABLED=1 go build -ldflags "-X main.version=${VERSION}" -o server ./cmd/evolution-go

FROM alpine:3.19.1 AS final

# poppler-utils provides pdftoppm, used to rasterize PDF page 1 for /send/media document thumbnails
RUN apk update && apk add --no-cache tzdata ffmpeg libjpeg-turbo libwebp poppler-utils

WORKDIR /app

COPY --from=build /build/server .
COPY --from=build /build/manager/dist ./manager/dist
COPY --from=build /build/VERSION ./VERSION

ENV TZ=America/Sao_Paulo

ENTRYPOINT ["/app/server"]
