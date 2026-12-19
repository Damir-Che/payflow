from __future__ import annotations

import httpx
import pytest

from app.tools import webhook_sink


@pytest.fixture
async def sink():
    webhook_sink.received.clear()
    transport = httpx.ASGITransport(app=webhook_sink.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://sink") as client:
        yield client
    webhook_sink.received.clear()


@pytest.mark.parametrize(("path", "status_code"), [("/webhook", 200), ("/fail", 500), ("/reject", 410)])
async def test_answers_by_path_and_remembers_request(sink, path, status_code):
    response = await sink.post(path, json={"payment_id": "p-1"}, headers={"X-Attempt": "2"})
    assert response.status_code == status_code

    (record,) = (await sink.get("/received")).json()
    assert record["path"] == path
    assert record["body"] == {"payment_id": "p-1"}
    assert record["headers"] == {"x-attempt": "2"}


async def test_non_json_body_is_kept_as_text(sink):
    await sink.post("/webhook", content=b"not json")
    assert (await sink.get("/received")).json()[0]["body"] == "not json"


@pytest.mark.parametrize(
    "body",
    ["[" * 300 + "]" * 300, "[" * 30_000 + "]" * 30_000, '{"a": NaN}', '{"a": 1e999}', '"\\ud800"'],
    ids=["nested", "deeply_nested", "nan", "infinity", "lone_surrogate"],
)
async def test_hostile_body_does_not_break_received(sink, body):
    assert (await sink.post("/webhook", content=body)).status_code == 200
    await sink.post("/webhook", json={"payment_id": "p-1"})

    response = await sink.get("/received")
    assert response.status_code == 200
    assert [item["body"] for item in response.json()] == [{"payment_id": "p-1"}, body]


async def test_deepest_allowed_metadata_stays_json(sink):
    metadata: dict = {}
    for _ in range(31):
        metadata = {"a": metadata}
    await sink.post("/webhook", json={"metadata": metadata})
    assert (await sink.get("/received")).json()[0]["body"] == {"metadata": metadata}


async def test_large_body_is_refused(sink):
    response = await sink.post("/webhook", content=b"x" * (webhook_sink.MAX_BODY_BYTES + 1))
    assert response.status_code == 413
    assert (await sink.get("/received")).json() == []


async def test_keeps_only_latest_requests(sink, monkeypatch):
    monkeypatch.setattr(webhook_sink, "KEEP_LAST", 2)
    for number in range(3):
        await sink.post("/webhook", json={"n": number})
    assert [item["body"]["n"] for item in (await sink.get("/received")).json()] == [2, 1]
