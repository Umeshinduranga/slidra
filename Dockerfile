# Stage 1: Build the Go binary
FROM golang:1.27-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /slidra ./cmd/limiter

# Stage 2: Minimal runtime image
FROM alpine:3

WORKDIR /app
COPY --from=builder /slidra /usr/local/bin/slidra
COPY rules.example.yaml /app/rules.example.yaml

ENV RULES_PATH=/app/rules.example.yaml

EXPOSE 8080

CMD ["slidra"]