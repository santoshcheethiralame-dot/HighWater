GO      ?= go
BIN     := bin/highwater
PKGS    := ./...

.DEFAULT_GOAL := help

.PHONY: help
help: ## show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
	  | awk 'BEGIN{FS=":.*?## "}{printf "  \033[1m%-12s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## compile the binary
	@mkdir -p bin
	$(GO) build -o $(BIN) ./cmd/highwater
	@echo "built $(BIN)"

.PHONY: doctor
doctor: build ## verify the environment end to end
	@./$(BIN) doctor

.PHONY: test
test: ## run tests with the race detector
	$(GO) test -race $(PKGS)

.PHONY: vet
vet: ## go vet
	$(GO) vet $(PKGS)

.PHONY: fmt
fmt: ## format all Go source
	@gofmt -w .
	@echo "gofmt: clean"

.PHONY: check
check: fmt vet test ## fmt + vet + test

.PHONY: up
up: ## start the local 3-node cluster
	@./cluster.sh up

.PHONY: down
down: ## tear the cluster down
	@./cluster.sh down

.PHONY: status
status: ## show cluster status
	@./cluster.sh status

.PHONY: clean
clean: ## remove build artifacts
	@rm -rf bin
	@echo "cleaned"
