.PHONY: ui build test test-all benchmark clean

ui:
	npm --prefix ui run build

build: ui
	CGO_ENABLED=0 go build -o dag ./cmd/dag

test:
	go test -race ./...

test-all: build
	go test -race ./...
	node --test sdk/ts/tests/sdk.test.ts
	python3 -m unittest sdk/py/tests/test_sdk.py

benchmark: build
	python3 benchmark/run_benchmark.py

clean:
	rm -f dag
