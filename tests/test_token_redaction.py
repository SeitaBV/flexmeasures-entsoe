"""
Tests that a failed ENTSO-E request raises an error without the API token in it.

entsoe-py sends the token as the securityToken query parameter, and requests puts the full URL into its error messages,
which end up in logs, in the error an automation run records, and in the job's stored traceback.
Only the HTTP call is replaced here: the client is made as the plugin makes it, and the query goes through entsoe-py.

``flexmeasures`` must be importable for these; if it is not installed, the module is skipped.
"""

import traceback

import pandas as pd
import pytest
import requests
from flask import Flask

pytest.importorskip("flexmeasures")

from flexmeasures_entsoe.utils import create_entsoe_client, redact_token  # noqa: E402

TOKEN = "0a1b2c3d-secret-entsoe-token"
URL = (
    "https://web-api.tp.entsoe.eu/api?documentType=A71&processType=A01&in_Domain=10YNL----------L&securityToken="
    + TOKEN
    + "&periodStart=202612022300&periodEnd=202612042300"
)
START = pd.Timestamp("2026-12-03", tz="Europe/Amsterdam")
END = START + pd.Timedelta(days=2)


@pytest.fixture(autouse=True)
def app_context():
    app = Flask("test")
    app.config["ENTSOE_AUTH_TOKEN"] = TOKEN
    with app.app_context():
        yield


def service_unavailable(*args, **kwargs) -> requests.Response:
    """What ENTSO-E answers during maintenance: HTTP 503, for the URL holding the token."""
    response = requests.Response()
    response.status_code = 503
    response.reason = "Service Unavailable"
    response.url = URL
    response._content = b"<html><body>Service Unavailable</body></html>"
    return response


def connection_refused(*args, **kwargs):
    """What requests raises when ENTSO-E cannot be reached, with the URL (and so the token) in its message."""
    raise requests.ConnectionError(
        f"HTTPSConnectionPool(host='web-api.tp.entsoe.eu', port=443): Max retries exceeded with url: /api?documentType=A71&securityToken={TOKEN}"
    )


@pytest.mark.parametrize(
    "fake_get, error_type",
    [
        (service_unavailable, requests.HTTPError),
        (connection_refused, requests.ConnectionError),
    ],
)
def test_failed_request_error_holds_no_token(monkeypatch, fake_get, error_type):
    """The error keeps its type, so callers can still catch it, but neither its message nor its traceback holds the token."""
    client = create_entsoe_client()
    # entsoe-py retries a connection error after a delay; keep the retries, but do not wait between them.
    client.retry_delay = 0
    monkeypatch.setattr(client.session, "get", fake_get)

    with pytest.raises(error_type) as exc_info:
        client.query_generation_forecast("NL", start=START, end=END)

    assert TOKEN not in str(exc_info.value)
    assert "securityToken=***" in str(exc_info.value)
    # The stored traceback (e.g. an RQ job's exc_info) must not show the original error either.
    assert TOKEN not in "".join(traceback.format_exception(exc_info.value))


def test_redact_token():
    assert redact_token(URL, TOKEN) == URL.replace(TOKEN, "***")
    # Also when the token appears outside the query parameter, e.g. in entsoe-py's logged request parameters.
    assert redact_token(f"token {TOKEN} used", TOKEN) == "token *** used"
    assert (
        redact_token(f"{{'securityToken': '{TOKEN}'}}", TOKEN)
        == "{'securityToken': '***'}"
    )
    # An empty token must not replace anything.
    assert redact_token("nothing secret", "") == "nothing secret"
