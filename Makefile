.PHONY: fmt lint golint test test-with-coverage integration-test

fmt lint golint test test-with-coverage:
	$(MAKE) -C v2 $@

# Requires Docker, services are started automatically in containers
integration-test:
	cd integration-tests && go test -count=1 -timeout 10m ./...
