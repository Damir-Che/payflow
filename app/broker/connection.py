from __future__ import annotations

import logging

from faststream.rabbit import Channel, RabbitBroker

from app.core.config import Settings

# предел на publish с confirm: зависший держит слот prefetch в consumer и проход в relay
PUBLISH_TIMEOUT_SECONDS = 10.0

# Сколько при остановке ждать текущие обработчики. Худший случай: шлюз 5 с + webhook 15 с + публикация
# retry 10 с. Не уложились - сообщение вернётся в очередь и потратит попытку. Меняя любое из чисел,
# проверьте остальные и stop_grace_period в docker-compose: он должен быть больше
GRACEFUL_TIMEOUT_SECONDS = 30.0


def make_broker(settings: Settings) -> RabbitBroker:
    return RabbitBroker(
        settings.rabbitmq_url,
        graceful_timeout=GRACEFUL_TIMEOUT_SECONDS,
        # встроенный логгер FastStream пишет своим форматом и без propagate
        logger=logging.getLogger("app.broker"),
        # on_return_raises: publish без подходящей очереди - ошибка, а не тихий успех
        default_channel=Channel(
            prefetch_count=settings.consumer_prefetch, publisher_confirms=True, on_return_raises=True
        ),
    )
