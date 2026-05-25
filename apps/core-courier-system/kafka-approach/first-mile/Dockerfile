FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git
WORKDIR /app
COPY go.mod ./
RUN go mod download
COPY . .
RUN go mod tidy && CGO_ENABLED=0 go build -o /first-mile .

FROM alpine:3.19
RUN apk --no-cache add ca-certificates
COPY --from=builder /first-mile /first-mile
ENTRYPOINT ["/first-mile"]
