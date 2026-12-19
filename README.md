# Payflow

Асинхронный процессинг платежей: API принимает платёж и сразу отвечает 202, consumer проводит
его через эмулятор шлюза и отправляет результат на `webhook_url`.

## Развёрнутый стенд

Можно проверить без установки:

| | |
|---|---|
| Документация API | http://78.17.114.240:8002/docs (Swagger UI: [`/swagger`](http://78.17.114.240:8002/swagger)) |
| Монитор | http://78.17.114.240:8004 |
| Приёмник вебхуков | http://78.17.114.240:9000/received |

Ключ API в документации уже подставлен. В мониторе видно путь каждого платежа, очереди и DLQ, там же
кнопки с готовыми сценариями. Это вспомогательная страница, в этот репозиторий она не входит.

## Локальный запуск

Нужен Docker Compose 2.24 или новее.

```bash
docker compose --profile demo up --build
```

| | |
|---|---|
| Документация API | http://localhost:8000/docs (Swagger UI: `/swagger`) |
| RabbitMQ | http://localhost:15672 (guest / guest) |
| Приёмник вебхуков | http://localhost:9000/received |

Ключ API: `local-dev-api-key`. Миграции накатываются при старте `api`. Порты и ключ меняются
в `.env`, образец в `.env.example`.

```bash
docker compose logs -f consumer outbox-relay   # логи обработки
docker compose --profile demo down -v          # остановить и удалить данные
```

## Примеры

### Создать платёж

```bash
curl -X POST http://localhost:8000/api/v1/payments \
     -H "X-API-Key: local-dev-api-key" \
     -H "Idempotency-Key: order-1042" \
     -H "Content-Type: application/json" \
     -d '{
           "amount": "1500.00",
           "currency": "RUB",
           "description": "Заказ #1042",
           "metadata": {"order_id": 1042},
           "webhook_url": "http://webhook-sink:9000/webhook"
         }'
```

Ответ `202 Accepted`:

```json
{"payment_id": "387f3d06-e0a9-417a-8b01-e0692283517b", "status": "pending", "created_at": "2026-12-18T14:08:42.209374Z"}
```

Тот же запрос ещё раз вернёт тот же `payment_id` и заголовок `Idempotent-Replayed: true`.

### Получить результат

Через 2-5 секунд, с `payment_id` из ответа:

```bash
curl -H "X-API-Key: local-dev-api-key" http://localhost:8000/api/v1/payments/<payment_id>
```

```json
{
  "payment_id": "387f3d06-e0a9-417a-8b01-e0692283517b",
  "amount": "1500.00",
  "currency": "RUB",
  "description": "Заказ #1042",
  "metadata": {"order_id": 1042},
  "status": "succeeded",
  "idempotency_key": "order-1042",
  "webhook_url": "http://webhook-sink:9000/webhook",
  "failure_reason": null,
  "created_at": "2026-12-18T14:08:42.209374Z",
  "processed_at": "2026-12-18T14:08:45.731902Z",
  "webhook_delivered_at": "2026-12-18T14:08:45.768415Z",
  "webhook_attempts": 1,
  "webhook_last_error": null
}
```

Примерно в 10% случаев шлюз отказывает: `"status": "failed"`, `"failure_reason": "declined by gateway"`.

### Посмотреть webhook

```bash
curl http://localhost:9000/received
```

На `webhook_url` приходит `POST` с заголовками `X-Payment-Id` и `X-Attempt`:

```json
{
  "event": "payment.processed",
  "payment_id": "387f3d06-e0a9-417a-8b01-e0692283517b",
  "status": "succeeded",
  "amount": "1500.00",
  "currency": "RUB",
  "description": "Заказ #1042",
  "metadata": {"order_id": 1042},
  "failure_reason": null,
  "created_at": "2026-12-18T14:08:42.209374Z",
  "processed_at": "2026-12-18T14:08:45.731902Z"
}
```

### Повторы и DLQ

Приёмник на `/fail` всегда отвечает 500:

```bash
curl -X POST http://localhost:8000/api/v1/payments \
     -H "X-API-Key: local-dev-api-key" \
     -H "Idempotency-Key: order-1043" \
     -H "Content-Type: application/json" \
     -d '{"amount": "99.90", "currency": "USD", "webhook_url": "http://webhook-sink:9000/fail"}'
```

Примерно через 10 секунд у платежа `"webhook_attempts": 3` и `"webhook_last_error": "получатель ответил 500"`,
а сообщение лежит в `payments.dlq`:

```bash
make dlq           # посмотреть, нужен jq
make dlq-replay    # вернуть в обработку
```

### Ошибки

Формат один, решение принимается по `code`:

```json
{"error": {"code": "idempotency_conflict", "message": "ключ идемпотентности 'order-1042' уже использован для другого запроса"}}
```

| Код | `code` | Когда |
|---|---|---|
| 400 | `idempotency_key_missing`, `idempotency_key_invalid` | нет `Idempotency-Key` или он не по формату |
| 401 | `unauthorized` | нет `X-API-Key` или он неверный |
| 404 | `payment_not_found` | нет такого платежа |
| 409 | `idempotency_conflict` | тот же ключ, другое тело |
| 422 | `validation_failed` | неверные данные, причины по полям в `fields` |

Остальные коды описаны в документации API. `make demo` проверяет успешный платёж и путь в DLQ
автоматически (нужны `curl` и `jq`).

## Как устроено

```mermaid
flowchart LR
    client[Клиент] -- "POST /api/v1/payments" --> api
    api -- "одна транзакция" --> db[("payments + outbox")]
    relay[outbox-relay] -- "забирает события" --> db
    relay -- "publish + confirm" --> q[/payments.new/]
    q --> consumer
    consumer -- "статус" --> db
    consumer -- "webhook" --> hook[webhook_url]
    consumer -. "временная ошибка" .-> retry[/"payments.retry.1s, .2s (TTL)"/]
    retry -. "TTL истёк" .-> q
    consumer -. "3 попытки или постоянная ошибка" .-> dlq[/payments.dlq/]
```

- **Outbox.** Платёж и событие пишутся в одной транзакции. Relay забирает события через
  `FOR UPDATE SKIP LOCKED` и отмечает их только после подтверждения брокера. Если RabbitMQ лежит,
  платежи принимаются и ждут.
- **Идемпотентность.** Ключ уникален в базе. Повтор с тем же телом возвращает тот же платёж,
  с другим - 409. Доставка at-least-once, поэтому consumer сверяется с базой: для проведённого
  платежа шлюз второй раз не вызывается.
- **Отказ шлюза (10%)** - это результат, а не сбой: статус `failed`, webhook отправляется, повторов нет.
- **Retry.** Всего три попытки с паузами 1 и 2 секунды, счёт общий для шлюза и webhook. Повторяются
  сеть, таймауты, 408, 425, 429 и 5xx. Остальные 3xx и 4xx и битые сообщения сразу уходят в DLQ.
- **DLQ.** Посмотреть: `make dlq`, вернуть в обработку: `make dlq-replay`.
- **Webhook** может прийти дважды, получатель различает повторы по `X-Payment-Id`. Внутренние адреса
  запрещены, в compose для приёмника сделано исключение (`WEBHOOK_ALLOW_INTERNAL_ADDRESSES`).

Сценарии лежат в `app/services`, правила платежа в `app/domain`. Они не зависят от FastAPI, SQLAlchemy
и FastStream.

## Тесты

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
make infra               # база и брокер
make test
make test-integration    # настоящий RabbitMQ, очереди payments.* удаляются
make lint                # ruff, mypy --strict
```

## Ограничения

- Если шлюз или база недоступны дольше трёх попыток, платёж остаётся в `pending`, а сообщение
  в DLQ ждёт `make dlq-replay`.
- Если consumer упал между ответом шлюза и записью в базу, шлюз вызовется ещё раз. Настоящему шлюзу
  нужно передавать `payment_id` как ключ идемпотентности.
- Webhook не подписывается, старые события из outbox не удаляются, метрик нет.
