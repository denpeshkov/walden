.PHONY: lint test postgres

WALDEN_TEST_POSTGRESQL_URL ?= postgres://walden:walden@localhost:5432/walden?sslmode=disable

lint:
	@golangci-lint run ./...

test:
	@WALDEN_TEST_POSTGRESQL_URL="$(WALDEN_TEST_POSTGRESQL_URL)" \
	go test -race -shuffle=on -count=1 ./...

postgres:
	@docker run -p 5432:5432 --rm -it $$(docker build -q .)
