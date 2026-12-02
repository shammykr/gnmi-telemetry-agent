FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/agent ./cmd/agent && \
    CGO_ENABLED=0 go build -o /out/gnmi-cli ./cmd/gnmi-cli && \
    CGO_ENABLED=0 go build -o /out/bench ./bench

FROM alpine:3.20
RUN apk add --no-cache iproute2 iputils
COPY --from=build /out/ /usr/local/bin/
COPY scripts/demo-interfaces.sh /usr/local/bin/demo-interfaces.sh
EXPOSE 9339 8080
ENTRYPOINT ["/usr/local/bin/demo-interfaces.sh"]
CMD ["agent"]
