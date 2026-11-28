GO ?= go
SEEDS ?= 200

.PHONY: all build test race vet fmt fmt-check sim-long cluster-start cluster-stop cluster-clean bench clean

all: fmt-check vet build test

build:
	$(GO) build -o bin/halyard ./cmd/halyard

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w .

fmt-check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

# Run the simulation tests with many more seeds.
sim-long:
	HALYARD_SEEDS=$(SEEDS) $(GO) test -timeout 60m -run 'TestSim' ./sim/

cluster-start:
	scripts/cluster.sh start

cluster-stop:
	scripts/cluster.sh stop

cluster-clean:
	scripts/cluster.sh clean

# Benchmark a running local cluster (start it with make cluster-start).
bench: build
	bin/halyard bench --clients 32 --duration 10s --reads 0.5

clean:
	rm -rf bin
