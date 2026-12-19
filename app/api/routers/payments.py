from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Body, Depends, Path, Response, status

from app.api.deps import IdempotencyKeyDep, UowFactoryDep, require_api_key
from app.api.errors import ApiError
from app.api.openapi import (
    CREATE_PAYMENT_RESPONSES,
    GET_PAYMENT_RESPONSES,
    PAYMENT_REQUEST_EXAMPLES,
)
from app.schemas.payments import PaymentAccepted, PaymentCreate, PaymentDetails
from app.services.create_payment import PaymentRequest, create_payment

router = APIRouter(prefix="/api/v1/payments", tags=["Платежи"], dependencies=[Depends(require_api_key)])


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentAccepted,
    operation_id="create_payment",
    summary="Создать платёж",
    response_description="Платёж принят в обработку или уже был создан с этим ключом",
    description=(
        "Сохраняет платёж в статусе `pending` и сразу отвечает. Результат придёт на `webhook_url`, "
        "его же вернёт `GET /api/v1/payments/{payment_id}`.\n\n"
        "Повтор с тем же `Idempotency-Key` и телом вернёт прежний платёж, второго списания не будет. "
        "Тот же ключ с другим телом - `409`.\n\n"
        "Ключ в примере обновляется при открытии страницы. Чтобы создать ещё один платёж "
        "или отправить другой пример, измените ключ или обновите страницу."
    ),
    responses=CREATE_PAYMENT_RESPONSES,
)
async def post_payment(
    data: Annotated[PaymentCreate, Body(openapi_examples=PAYMENT_REQUEST_EXAMPLES)],
    idempotency_key: IdempotencyKeyDep,
    uow_factory: UowFactoryDep,
    response: Response,
) -> PaymentAccepted:
    request = PaymentRequest(
        amount=data.amount,
        currency=data.currency,
        description=data.description,
        metadata=data.metadata,
        webhook_url=data.webhook_url,
    )
    result = await create_payment(uow_factory, request, idempotency_key)

    if result.replayed:
        response.headers["Idempotent-Replayed"] = "true"
    payment = result.payment
    return PaymentAccepted(payment_id=payment.id, status=payment.status, created_at=payment.created_at)


@router.get(
    "/{payment_id}",
    response_model=PaymentDetails,
    operation_id="get_payment",
    summary="Получить платёж",
    description="Возвращает статус платежа, причину отказа и состояние доставки webhook.",
    response_description="Платёж найден",
    responses=GET_PAYMENT_RESPONSES,
)
async def get_payment(
    payment_id: Annotated[str, Path(description="`payment_id` из ответа на создание платежа")],
    uow_factory: UowFactoryDep,
) -> PaymentDetails:
    # невалидный uuid = 404, а не 422
    try:
        parsed = uuid.UUID(payment_id)
    except ValueError:
        parsed = None
    payment = None
    if parsed is not None:
        async with uow_factory() as uow:
            payment = await uow.payments.get(parsed)
    if payment is None:
        raise ApiError(status.HTTP_404_NOT_FOUND, "payment_not_found", f"платёж {payment_id} не найден")
    return PaymentDetails.model_validate(payment)
