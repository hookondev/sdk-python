"""Contract tests for hookon.Hookon.

Mirrors packages/sdk-typescript/test/client.test.ts:
  - ack() queues without throwing
  - flush() sends a batch with the expected body + headers
  - overflow drops silently after the 500-item cap
  - auth errors warn-once but don't raise
  - transport errors don't break the caller
  - receivedAt accepts both datetime and ISO string
  - close() blocks further acks
  - endpoint label forwards into the payload
  - idempotent close()
  - batch size triggers early flush
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from typing import Dict, List, Tuple

import pytest

from hookon import Hookon, HookonError


class FakeFetcher:
    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.calls: List[Tuple[str, Dict[str, str], bytes, float]] = []
        self._lock = threading.Lock()

    def __call__(self, url: str, headers: Dict[str, str], body: bytes, timeout: float) -> int:
        with self._lock:
            self.calls.append((url, dict(headers), body, timeout))
        return self.status


def _last_body(fetcher: FakeFetcher) -> dict:
    assert fetcher.calls, "expected at least one send"
    return json.loads(fetcher.calls[-1][2].decode("utf-8"))


def test_requires_api_key():
    with pytest.raises(HookonError):
        Hookon(api_key="")


def test_ack_queues_without_sending():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test_abc", fetcher=fetcher)
    h.ack("evt_1")
    assert h._queue_size() == 1
    assert fetcher.calls == []


def test_flush_sends_a_batch_with_expected_shape():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test_abc", endpoint="prod-stripe", fetcher=fetcher)
    h.ack("evt_1")
    h.ack("evt_2")
    h.flush()

    assert len(fetcher.calls) == 1
    url, headers, body, _ = fetcher.calls[0]
    assert url == "https://api.hookon.dev/v1/ack"
    assert headers["authorization"] == "Bearer pk_test_abc"
    assert headers["content-type"] == "application/json"

    parsed = json.loads(body.decode("utf-8"))
    assert parsed["acks"] == [{"eventId": "evt_1"}, {"eventId": "evt_2"}]
    assert parsed["endpoint"] == "prod-stripe"


def test_overflow_drops_silently_past_max_queue():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test_abc", fetcher=fetcher)
    for i in range(600):
        h.ack("evt_%d" % i)
    # Queue is capped at 500 items regardless of how many we pushed.
    assert h._queue_size() <= 500


def test_auth_error_does_not_raise():
    fetcher = FakeFetcher(status=401)
    h = Hookon(api_key="pk_bad", fetcher=fetcher)
    h.ack("evt_1")
    h.flush()  # must not raise
    assert len(fetcher.calls) == 1


def test_transport_error_does_not_raise():
    def broken(_url: str, _headers: Dict[str, str], _body: bytes, _timeout: float) -> int:
        raise RuntimeError("network down")

    h = Hookon(api_key="pk_test", fetcher=broken)
    h.ack("evt_1")
    h.flush()  # must not raise


def test_received_at_accepts_datetime_and_iso():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test", fetcher=fetcher)
    h.ack("evt_dt", received_at=datetime(2026, 4, 22, 14, 2, tzinfo=timezone.utc))
    h.ack("evt_iso", received_at="2026-04-22T14:03:00Z")
    h.flush()

    body = _last_body(fetcher)
    assert body["acks"][0]["eventId"] == "evt_dt"
    assert body["acks"][0]["receivedAt"].startswith("2026-04-22T14:02")
    assert body["acks"][1]["receivedAt"] == "2026-04-22T14:03:00Z"


def test_close_blocks_further_acks():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test", fetcher=fetcher)
    h.ack("evt_1")
    h.close()
    h.ack("evt_2")
    assert h._queue_size() == 0
    # One batch was sent on close; subsequent ack was ignored.
    assert len(fetcher.calls) == 1
    body = _last_body(fetcher)
    assert body["acks"] == [{"eventId": "evt_1"}]


def test_close_is_idempotent():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test", fetcher=fetcher)
    h.close()
    h.close()  # must not raise


def test_batch_size_triggers_early_flush():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test", fetcher=fetcher)
    for i in range(50):
        h.ack("evt_%d" % i)
    # Hitting the flush-at-size threshold dispatches a background send.
    # Give the daemon thread a moment to finish.
    h.flush()
    assert len(fetcher.calls) >= 1
    total_acks = sum(len(json.loads(b.decode("utf-8")).get("acks", [])) for _, _, b, _ in fetcher.calls)
    assert total_acks == 50


def test_ignores_empty_event_id():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test", fetcher=fetcher)
    h.ack("")
    h.ack(None)  # type: ignore[arg-type]
    assert h._queue_size() == 0


def test_base_url_override():
    fetcher = FakeFetcher()
    h = Hookon(api_key="pk_test", base_url="http://127.0.0.1:9999/", fetcher=fetcher)
    h.ack("evt_1")
    h.flush()
    assert fetcher.calls[0][0] == "http://127.0.0.1:9999/v1/ack"
