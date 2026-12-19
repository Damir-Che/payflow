from __future__ import annotations

import pytest

from app.core.config import DEMO_API_KEY, Settings


def test_production_refuses_demo_api_key():
    with pytest.raises(ValueError, match="API_KEY"):
        Settings(env="production", api_key=DEMO_API_KEY)


def test_production_accepts_own_key():
    assert Settings(env="production", api_key="s3cret-enough").api_key == "s3cret-enough"


def test_production_refuses_api_key_in_docs_page():
    with pytest.raises(ValueError, match="DOCS_PREAUTHORIZE_API_KEY"):
        Settings(env="production", api_key="s3cret-enough", docs_preauthorize_api_key=True)


def test_production_refuses_webhooks_to_internal_network():
    with pytest.raises(ValueError, match="WEBHOOK_ALLOW_INTERNAL_ADDRESSES"):
        Settings(env="production", api_key="s3cret-enough", webhook_allow_internal_addresses=True)


def test_gateway_delay_bounds_are_checked():
    with pytest.raises(ValueError, match="GATEWAY_DELAY"):
        Settings(gateway_delay_min_seconds=5, gateway_delay_max_seconds=2)


def test_unknown_env_is_rejected():
    with pytest.raises(ValueError):
        Settings(env="Production")


def test_validation_error_does_not_leak_secrets():
    with pytest.raises(ValueError) as error:
        Settings(api_key="top-secret-key", gateway_delay_min_seconds=5, gateway_delay_max_seconds=2)
    assert "top-secret-key" not in str(error.value)


def test_retry_delays_double_and_number_one_less_than_attempts():
    settings = Settings(consumer_max_attempts=4, retry_base_delay_seconds=0.5)
    assert settings.retry_delays_seconds() == (0.5, 1.0, 2.0)
    assert Settings(consumer_max_attempts=1).retry_delays_seconds() == ()
