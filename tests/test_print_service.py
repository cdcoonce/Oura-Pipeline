"""Tests for PrintServiceResource against a local stub HTTP server."""

import json
import logging
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest

from dagster_project.defs.print_service import PrintServiceResource

TOKEN = "tok-made-up-123"
BODY = {"day": "2031-03-14", "sleep_minutes": 421, "bed_start": "23:12"}


class _Stub:
    """Local server that records requests and answers a chosen status."""

    def __init__(self, status: int) -> None:
        self.status = status
        self.requests: list[dict[str, Any]] = []
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", 0))
                stub.requests.append(
                    {
                        "path": self.path,
                        "auth": self.headers.get("Authorization"),
                        "content_type": self.headers.get("Content-Type"),
                        "body": json.loads(self.rfile.read(length) or b"null"),
                    }
                )
                self.send_response(stub.status)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, *args: Any) -> None:
                return

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> "_Stub":
        self.thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture()
def stub_201() -> Iterator[_Stub]:
    with _Stub(201) as stub:
        yield stub


def test_o5_posts_json_with_bearer_token(stub_201: _Stub) -> None:
    resource = PrintServiceResource(url=stub_201.url, token=TOKEN)
    assert resource.post_sleep(BODY) == 201
    (seen,) = stub_201.requests
    assert seen["path"] == "/v1/sleep"
    assert seen["auth"] == f"Bearer {TOKEN}"
    assert seen["content_type"].startswith("application/json")
    assert seen["body"] == BODY


@pytest.mark.parametrize("suffix", ["", "/", "//"])
def test_o5_exactly_one_slash_whatever_the_trailing_slash(
    stub_201: _Stub, suffix: str
) -> None:
    PrintServiceResource(url=stub_201.url + suffix, token=TOKEN).post_sleep(BODY)
    assert stub_201.requests[0]["path"] == "/v1/sleep"


def test_o5_200_is_accepted() -> None:
    with _Stub(200) as stub:
        assert PrintServiceResource(url=stub.url, token=TOKEN).post_sleep(BODY) == 200


@pytest.mark.parametrize("status", [204, 400, 401, 404, 500])
def test_o5_other_status_raises_naming_status_without_secrets(
    status: int, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    with _Stub(status) as stub:
        with pytest.raises(RuntimeError) as err:
            PrintServiceResource(url=stub.url, token=TOKEN).post_sleep(BODY)
    assert str(status) in str(err.value)
    leaks = [TOKEN, "421", "23:12"]
    text = str(err.value) + "\n" + caplog.text
    for leak in leaks:
        assert leak not in text


@pytest.mark.parametrize("status", [403, 422, 302])
def test_o5_refusal_statuses_raise(status: int) -> None:
    with _Stub(status) as stub:
        with pytest.raises(RuntimeError) as err:
            PrintServiceResource(url=stub.url, token=TOKEN).post_sleep(BODY)
    assert str(status) in str(err.value)


def test_o5_connection_failure_raises_runtime_error_without_secrets(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    with _Stub(201) as stub:
        dead_url = stub.url
    with pytest.raises(RuntimeError) as err:
        PrintServiceResource(url=dead_url, token=TOKEN).post_sleep(BODY)
    text = str(err.value) + "\n" + caplog.text
    assert TOKEN not in text
    assert "421" not in text
    assert err.value.__cause__ is None or TOKEN not in str(err.value.__cause__)


def test_o5_uses_timeout_of_ten_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    class _Response:
        status_code = 201

    def fake_post(url: str, **kwargs: Any) -> _Response:
        seen["url"] = url
        seen.update(kwargs)
        return _Response()

    monkeypatch.setattr("dagster_project.defs.print_service.requests.post", fake_post)
    PrintServiceResource(url="http://example.invalid/", token=TOKEN).post_sleep(BODY)
    assert seen["timeout"] == 10
    assert seen["url"] == "http://example.invalid/v1/sleep"


@pytest.mark.parametrize("suffix", ["", "/"])
def test_o5_posts_to_the_exact_url_string(
    monkeypatch: pytest.MonkeyPatch, suffix: str
) -> None:
    # The stub server collapses a double slash, so only the string handed to
    # requests.post can show one.
    urls: list[str] = []

    class _Response:
        status_code = 200

    def fake_post(url: str, **kwargs: Any) -> _Response:
        urls.append(url)
        return _Response()

    monkeypatch.setattr("dagster_project.defs.print_service.requests.post", fake_post)
    PrintServiceResource(url="http://example.invalid" + suffix, token=TOKEN).post_sleep(
        BODY
    )
    assert urls == ["http://example.invalid/v1/sleep"]
