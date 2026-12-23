.PHONY: fmt lint test test-with-coverage integration-test
# TODO: When Go 1.9 is released vendor folder should be ignored automatically
PACKAGES=`go list ./... | grep -v vendor | grep -v mocks`

# Requires golangci-lint, see https://golangci-lint.run/docs/welcome/install/
fmt:
	golangci-lint fmt ./...
	cd integration-tests && golangci-lint fmt ./...

lint:
	golangci-lint run ./...
	cd integration-tests && golangci-lint run ./...

test:
	TEST_FAILED= ; \
	for pkg in ${PACKAGES}; do \
		go test $$pkg || TEST_FAILED=1; \
	done; \
	[ -z "$$TEST_FAILED" ]

test-with-coverage:
	echo "" > coverage.out
	echo "mode: set" > coverage-all.out
	TEST_FAILED= ; \
	for pkg in ${PACKAGES}; do \
		go test -coverprofile=coverage.out -covermode=set $$pkg || TEST_FAILED=1; \
		tail -n +2 coverage.out >> coverage-all.out; \
	done; \
	[ -z "$$TEST_FAILED" ]
	#go tool cover -html=coverage-all.out

# Requires Docker, services are started automatically in containers
integration-test:
	cd integration-tests && go test -count=1 -timeout 10m ./...
