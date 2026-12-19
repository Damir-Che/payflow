from enum import StrEnum

from app.domain.payment import Currency, PaymentStatus

__all__ = ["Currency", "PaymentStatus", "enum_values"]


def enum_values(enum_cls: type[StrEnum]) -> list[str]:
    # SQLAlchemy по умолчанию кладёт в ENUM имена членов, а не значения
    return [member.value for member in enum_cls]
