VERSION ?= 0.1.0
GO ?= go
BIN := bin/faultline

.PHONY: all build test race vet staticcheck fmt sim

all: build

build:
	$(GO) build -trimpath -ldflags "-X main.version=$(VERSION)" -o $(BIN) ./cmd/faultline

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

staticcheck:
	$(GO) run honnef.co/go/tools/cmd/staticcheck@latest ./...

fmt:
	$(GO) fmt ./...

sim:
	$(GO) run ./cmd/faultline sim --seeds 1-20 --nodes 3
