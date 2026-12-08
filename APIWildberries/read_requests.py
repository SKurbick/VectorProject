"""Bounded retries for WB read requests, including POST-based stock reads."""

import time

import requests

from logger import app_logger as logger


def read_request(request, url, *, attempts=3, **kwargs):
    kwargs.setdefault("timeout", (10, 30))
    for attempt in range(1, attempts + 1):
        try:
            response = request(url, **kwargs)
            response.raise_for_status()
            return response
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
            if isinstance(exc, requests.HTTPError):
                status = exc.response.status_code
                if status != 429 and status < 500:
                    raise
            if attempt == attempts:
                raise
            logger.warning("WB: повтор чтения {}/{} после {}", attempt, attempts, type(exc).__name__)
            time.sleep(min(5 * attempt, 10))
