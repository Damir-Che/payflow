.DEFAULT_GOAL := help
# порты и учётные данные из .env, те же что у compose
-include .env
POSTGRES_PORT ?= 5433
POSTGRES_USER ?= postgres
POSTGRES_PASSWORD ?= password
POSTGRES_DB ?= payments
RABBITMQ_PORT ?= 5672
RABBITMQ_MANAGEMENT_PORT ?= 15672
RABBITMQ_USER ?= guest
RABBITMQ_PASSWORD ?= guest
API_PORT ?= 8000
API_KEY ?= local-dev-api-key
WEBHOOK_SINK_PORT ?= 9000

POSTGRES_URL = postgresql+asyncpg://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@127.0.0.1:$(POSTGRES_PORT)
TEST_DATABASE_URL ?= $(POSTGRES_URL)/payments_test
TEST_RABBITMQ_URL ?= amqp://$(RABBITMQ_USER):$(RABBITMQ_PASSWORD)@127.0.0.1:$(RABBITMQ_PORT)/
TEST_ENV = DATABASE_URL=$(TEST_DATABASE_URL) RABBITMQ_URL=$(TEST_RABBITMQ_URL)

.PHONY: help up down logs restart infra test test-integration coverage check-migrations lint format \
	migrate demo dlq dlq-replay psql clean

help: ## Показать список команд
	@grep -hE '^[a-zA-Z_-]+:.*?## .*$$' Makefile | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-17s\033[0m %s\n", $$1, $$2}'

up: ## Поднять всё: базу, брокер, api, consumer, relay и приёмник вебхуков
	docker compose --profile demo up --build -d --wait
	@echo ""
	@echo "  API docs       http://localhost:$(API_PORT)/docs   (X-API-Key: $(API_KEY))"
	@echo "  RabbitMQ UI    http://localhost:$(RABBITMQ_MANAGEMENT_PORT)   ($(RABBITMQ_USER) / $(RABBITMQ_PASSWORD))"
	@echo "  Webhook sink   http://localhost:$(WEBHOOK_SINK_PORT)/received"
	@echo ""

down: ## Остановить и убрать контейнеры вместе с данными
	docker compose --profile demo down -v

logs: ## Логи consumer и relay
	docker compose logs -f consumer outbox-relay

restart: ## Пересобрать и перезапустить приложение (без базы и брокера)
	docker compose --profile demo up --build -d api consumer outbox-relay webhook-sink

infra: ## Только база и брокер, для тестов и запуска без Docker
	docker compose up -d --wait postgres rabbitmq

test: ## Тесты без RabbitMQ (нужна база: make infra)
	$(TEST_ENV) pytest

test-integration: ## Тесты на настоящем RabbitMQ (make infra, consumer и relay остановлены)
	$(TEST_ENV) pytest -m integration

coverage: ## Все тесты с общим отчётом о покрытии
	$(TEST_ENV) pytest --cov --cov-report=
	$(TEST_ENV) pytest -m integration --cov --cov-append --cov-report=term-missing

check-migrations: ## Убедиться, что миграции не разошлись с моделями
	$(TEST_ENV) alembic upgrade head && $(TEST_ENV) alembic check

lint: ## Проверить стиль, формат и типы
	ruff check . && ruff format --check . && mypy

format: ## Отформатировать код
	ruff format . && ruff check --fix .

migrate: ## Накатить миграции на базу из compose (api при старте делает это сам)
	DATABASE_URL=$(POSTGRES_URL)/$(POSTGRES_DB) alembic upgrade head

demo: ## Сквозная проверка: платёж → webhook, платёж → retry → DLQ
	bash ./scripts/demo.sh

dlq-replay: ## Вернуть сообщения из DLQ в обработку
	docker compose exec consumer python -m app.tools.dlq_replay

dlq: ## Показать сообщения в DLQ (не забирая их)
	@curl -s -u $(RABBITMQ_USER):$(RABBITMQ_PASSWORD) -X POST "http://localhost:$(RABBITMQ_MANAGEMENT_PORT)/api/queues/%2F/payments.dlq/get" \
		-H 'Content-Type: application/json' -d '{"count":50,"ackmode":"ack_requeue_true","encoding":"auto"}' \
		| jq '.[] | {payload: (.payload | fromjson? // .), headers: .properties.headers}'

psql: ## Открыть psql в контейнере базы
	docker compose exec postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

clean: ## Убрать временные файлы
	find . -type d \( -name __pycache__ -o -name .pytest_cache -o -name .ruff_cache \) -prune -exec rm -rf {} +
