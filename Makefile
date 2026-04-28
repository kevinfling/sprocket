.PHONY: all test bench race fmt vet clean examples

all: fmt vet test

test:
	go test -race -count=1 -v ./...

bench:
	go test -bench=. -benchmem -count=5 ./benchmarks/ ./... | tee bench.txt

race:
	go test -race -count=1 ./...

fmt:
	go fmt ./...

vet:
	go vet ./...

clean:
	rm -f *.out *.test bench.txt

examples:
	@for dir in examples/*/; do \
		if [ -f "$$dir/main.go" ]; then \
			echo "=== $$dir ==="; \
			go build -o /dev/null "./$$dir" || exit 1; \
		fi \
	done
