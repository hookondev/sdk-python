"""Internal client implementation. See ``hookon.Hookon`` for the public API.

Design rules (mirrors ``@hookon/sdk`` TypeScript):
  * Zero runtime dependencies (stdlib only).
  * ``ack()`` never raises; it queues and returns synchronously.
  * Batches up to 50 acks or 2 seconds, whichever first.
  * In-memory buffer of 500; overflow is dropped silently with a one-shot warn.
  * Transport errors are warned to ``logging`` at most once per failure mode.
"""

from __future__ import annotations

import json
import logging
import sys
import threading
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Union
from urllib import request as urlrequest
from urllib.error import HTTPError, URLError

_DEFAULT_BASE_URL = "https://api.hookon.dev"
_MAX_QUEUE = 500
_FLUSH_AT_SIZE = 50
_FLUSH_INTERVAL_SEC = 2.0
_REQUEST_TIMEOUT_SEC = 5.0

_log = logging.getLogger("hookon")


class HookonError(Exception):
    """Raised only from the constructor for configuration errors. ``ack()`` itself never raises."""


# A fetcher has the signature (url, headers, body_bytes, timeout) -> status_code.
# Returning an int makes mocking trivial; the real one uses urllib.
Fetcher = Callable[[str, Dict[str, str], bytes, float], int]


class Hookon:
    """Client for the Hookon reconciliation API.

    Example::

        from hookon import Hookon

        hookon = Hookon(api_key=os.environ["HOOKON_API_KEY"])

        @app.post("/webhooks/stripe")
        def stripe_webhook(request):
            event = verify_stripe_signature(request)
            handle_event(event)
            hookon.ack(event["id"])
            return 200, ""
    """

    def __init__(
        self,
        api_key: str,
        *,
        endpoint: Optional[str] = None,
        base_url: str = _DEFAULT_BASE_URL,
        fetcher: Optional[Fetcher] = None,
    ) -> None:
        if not api_key:
            raise HookonError("api_key is required")
        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._endpoint_label = endpoint
        self._fetcher: Fetcher = fetcher if fetcher is not None else _default_fetcher

        self._lock = threading.Lock()
        self._queue: List[Dict[str, Any]] = []
        self._timer: Optional[threading.Timer] = None
        self._closed = False
        self._warned: set = set()
        self._inflight = threading.Event()
        self._inflight.set()  # nothing in flight initially

    # ------------------------------------------------------------------ public

    def ack(
        self,
        event_id: str,
        *,
        received_at: Union[datetime, str, None] = None,
    ) -> None:
        """Queue an ack for a provider event ID (for example Stripe ``evt_abc123``).

        Synchronous. Never raises. The actual HTTP send happens in the background
        on a batch timer (50 entries or 2 seconds, whichever first).
        """
        try:
            if self._closed:
                return
            if not isinstance(event_id, str) or not event_id:
                return

            with self._lock:
                if len(self._queue) >= _MAX_QUEUE:
                    self._warn_once(
                        "overflow",
                        "dropping ack for %s, buffer full (%d)" % (event_id, _MAX_QUEUE),
                    )
                    return

                entry: Dict[str, Any] = {"eventId": event_id}
                if received_at is not None:
                    entry["receivedAt"] = _normalize_iso(received_at)
                self._queue.append(entry)

                size = len(self._queue)

            if size >= _FLUSH_AT_SIZE:
                self._schedule_flush(0.0)
            elif self._timer is None:
                self._schedule_flush(_FLUSH_INTERVAL_SEC)
        except Exception as exc:  # pragma: no cover, defensive only
            self._warn_once("internal", "ack failed internally: %s" % exc)

    def flush(self) -> None:
        """Force-flush any pending acks and wait for the in-flight request to settle."""
        with self._lock:
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
        self._send_batch()
        self._inflight.wait(timeout=_REQUEST_TIMEOUT_SEC + 1.0)

    def close(self) -> None:
        """Stop accepting new acks and flush whatever is queued."""
        self._closed = True
        self.flush()

    # --- introspection used by tests ---------------------------------------

    def _queue_size(self) -> int:
        with self._lock:
            return len(self._queue)

    # ------------------------------------------------------------------ inner

    def _schedule_flush(self, delay_sec: float) -> None:
        with self._lock:
            if self._timer is not None:
                self._timer.cancel()
            if delay_sec <= 0:
                self._timer = None
                t = threading.Thread(target=self._send_batch, daemon=True)
                t.start()
                return

            def _fire() -> None:
                with self._lock:
                    self._timer = None
                self._send_batch()

            self._timer = threading.Timer(delay_sec, _fire)
            self._timer.daemon = True
            self._timer.start()

    def _send_batch(self) -> None:
        with self._lock:
            if not self._queue:
                return
            batch = self._queue
            self._queue = []

        body: Dict[str, Any] = {"acks": batch}
        if self._endpoint_label:
            body["endpoint"] = self._endpoint_label

        payload = json.dumps(body, separators=(",", ":")).encode("utf-8")
        headers = {
            "content-type": "application/json",
            "authorization": "Bearer %s" % self._api_key,
            "user-agent": "hookon-python/0.1.0",
        }
        url = "%s/v1/ack" % self._base_url

        self._inflight.clear()
        try:
            try:
                status = self._fetcher(url, headers, payload, _REQUEST_TIMEOUT_SEC)
            except Exception as exc:
                self._warn_once("transport", "ack request errored: %s" % exc)
                return

            if status in (401, 403):
                self._warn_once("auth", "auth rejected (%d); check api_key" % status)
                return
            if not 200 <= status < 300:
                self._warn_once("transport", "ack request failed with %d" % status)
        finally:
            self._inflight.set()

    def _warn_once(self, key: str, message: str) -> None:
        if key in self._warned:
            return
        self._warned.add(key)
        _log.warning("%s (further messages of this kind suppressed)", message)
        # Also print to stderr so users who haven't configured logging still see it.
        try:
            sys.stderr.write("[hookon] %s\n" % message)
        except Exception:  # pragma: no cover
            pass


# --------------------------------------------------------------------- helpers


def _normalize_iso(value: Union[datetime, str]) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()
    return value


def _default_fetcher(url: str, headers: Dict[str, str], body: bytes, timeout: float) -> int:
    """Default HTTP sender using stdlib ``urllib.request``. Returns the HTTP status code."""
    req = urlrequest.Request(url, data=body, method="POST")
    for k, v in headers.items():
        req.add_header(k, v)
    try:
        with urlrequest.urlopen(req, timeout=timeout) as res:
            return int(res.status)
    except HTTPError as exc:
        # urllib raises on non-2xx; keep the status code so we can handle it normally.
        return int(exc.code)
    except URLError:
        raise
