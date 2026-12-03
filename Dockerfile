FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.22
RUN adduser -D -u 10001 raft && mkdir -p /data && chown raft /data
COPY --from=build /out/ /usr/local/bin/
USER raft
VOLUME /data
EXPOSE 7000
ENTRYPOINT ["kvserver"]
