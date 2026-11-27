COMPOSE ?= docker compose

# Long-running services `make up` waits on. One-shot jobs can't be in this
# list: `compose up --wait` treats any exited container as a failure, even
# with exit code 0. collector-ready runs as a dependency; dashboards-init is
# run explicitly afterwards so its exit code fails `make up`.
SERVICES := order-service inventory-service payment-service order-consumer postgres kafka kafka-ui opensearch opensearch-dashboards data-prepper otel-collector

.PHONY: up down logs test scenarios verify test-scripts postman

## up: build and start the whole stack, waiting until services are healthy
up:
	$(COMPOSE) up -d --build --wait --wait-timeout 300 $(SERVICES)
	$(COMPOSE) run --rm dashboards-init
	@echo "order-service: http://localhost:$${ORDER_SERVICE_PORT:-8080}  dashboards: http://localhost:$${DASHBOARDS_PORT:-5601}  kafka-ui: http://localhost:$${KAFKA_UI_PORT:-8090}"

## down: stop everything and delete volumes
down:
	$(COMPOSE) down -v --remove-orphans

## logs: follow logs of all containers
logs:
	$(COMPOSE) logs -f --tail=100

## test: run Go unit tests
test:
	go test ./...

## scenarios: fire the 6 demo scenarios and print each trace_id (needs curl, jq)
scenarios:
	scripts/scenarios.sh

## verify: fire the scenarios and assert spans, logs and Postgres rows per trace_id
verify:
	COMPOSE="$(COMPOSE)" scripts/verify.sh

## test-scripts: test the verify assertion helpers against span fixtures (needs jq)
test-scripts:
	scripts/verify_test.sh

## postman: run the Postman collection with the Postman CLI
postman:
	postman collection run postman/scenarios.postman_collection.json --env-var "base_url=$${BASE_URL:-http://localhost:$${ORDER_SERVICE_PORT:-8080}}"
