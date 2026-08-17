.PHONY: build test test-unit bench up down demo logs clean

# Build all modules (skip tests for speed)
build:
	mvn clean package -DskipTests

# Run all tests across all modules
test:
	mvn test

# Unit tests only — no broker startup required
test-unit:
	mvn test -pl conduit-core,merchantrisk-core

# Run JMH benchmarks — writes results to benchmarks/results.txt
bench:
	mvn clean package -pl conduit-bench -DskipTests
	java --enable-preview -jar conduit-bench/target/benchmarks.jar \
		-wi 3 -i 5 -f 1 -rf text -rff benchmarks/results.txt
	@echo "Results written to benchmarks/results.txt"

# Start full stack: 3 broker nodes + API + Prometheus + Grafana
up:
	docker compose up --build -d
	@echo "Waiting for services..."
	@sleep 15
	@echo "Stack ready:"
	@echo "  Broker:     localhost:9092"
	@echo "  API:        http://localhost:8090/v1/evaluate"
	@echo "  Prometheus: http://localhost:9090"
	@echo "  Grafana:    http://localhost:3000  (admin/conduit)"

# Stop all services
down:
	docker compose down -v

# Smoke-test the running stack
demo:
	@echo "=== FLAG: high-value international ==="
	curl -s -X POST http://localhost:8090/v1/evaluate \
		-H "Content-Type: application/json" \
		-d '{"merchantId":"m1","deviceId":"d1","amount":75000,"cardCountry":"US","hourOfDay":14,"merchantAgeDays":60,"cardBin":"411111","isInternational":false}' | python -m json.tool
	@echo ""
	@echo "=== BLOCK: new merchant large txn ==="
	curl -s -X POST http://localhost:8090/v1/evaluate \
		-H "Content-Type: application/json" \
		-d '{"merchantId":"new-m","deviceId":"d1","amount":15000,"cardCountry":"IN","hourOfDay":14,"merchantAgeDays":10,"cardBin":"411111","isInternational":false}' | python -m json.tool
	@echo ""
	@echo "=== ALLOW: safe transaction ==="
	curl -s -X POST http://localhost:8090/v1/evaluate \
		-H "Content-Type: application/json" \
		-d '{"merchantId":"safe-m","deviceId":"d1","amount":500,"cardCountry":"IN","hourOfDay":14,"merchantAgeDays":90,"cardBin":"411111","isInternational":false}' | python -m json.tool

# Stream broker logs
logs:
	docker compose logs -f conduit-1

# Remove build artifacts
clean:
	mvn clean
	docker compose down -v --remove-orphans 2>/dev/null || true
