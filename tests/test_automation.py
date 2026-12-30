"""Registration and schema tests for the ENTSO-E price automation."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from importlib import import_module
import time
from types import SimpleNamespace

from entsoe.exceptions import NoMatchingDataError
from marshmallow import ValidationError
from flask import Flask
import pandas as pd
import pytest

pytest.importorskip("flexmeasures.data.automations")

from flexmeasures_entsoe import __automation_types__, utils  # noqa: E402
from flexmeasures_entsoe.prices.automation import (  # noqa: E402
    EntsoeDayAheadPriceConfigSchema,
    EntsoeDayAheadPriceImporter,
    EntsoeDayAheadPriceParametersSchema,
)
from flexmeasures_entsoe.prices import automation as automation_module  # noqa: E402


class FakeSensor:
    id = 42
    name = "Day-ahead prices"
    event_resolution = timedelta(minutes=15)


class FakeLog:
    def info(self, *args):
        pass

    def debug(self, *args):
        pass


class FakeClient:
    def __init__(self, prices):
        self.prices = prices
        self.calls = []

    def query_day_ahead_prices(self, country_code, start, end):
        self.calls.append((country_code, start, end))
        return self.prices


def make_generator():
    generator = object.__new__(EntsoeDayAheadPriceImporter)
    generator._config = {
        "sensor": FakeSensor(),
        "country_code": "NL",
        "country_timezone": "Europe/Amsterdam",
    }
    generator._data_source = "automation source"
    return generator


def prepare_compute(monkeypatch, prices):
    start = pd.Timestamp("2026-09-24", tz="Europe/Amsterdam")
    end = start + pd.Timedelta(hours=1)
    now = datetime(2026, 9, 23, 18, tzinfo=timezone.utc)
    client = FakeClient(prices)
    monkeypatch.setattr(
        automation_module,
        "parse_from_and_to_dates",
        lambda *args, **kwargs: (start, end),
    )
    monkeypatch.setattr(automation_module, "create_entsoe_client", lambda: client)
    monkeypatch.setattr(
        automation_module, "start_import_log", lambda *args: (FakeLog(), now)
    )
    monkeypatch.setattr(
        automation_module, "resample_if_needed", lambda series, sensor: series
    )
    monkeypatch.setattr(
        automation_module,
        "entsoe_series_to_beliefs",
        lambda *args: "beliefs",
    )
    return client, start, end


def test_day_ahead_price_automation_registration():
    handler = __automation_types__[0]

    assert handler.type_id == "entsoe-day-ahead-prices"
    assert handler.generator_class is EntsoeDayAheadPriceImporter
    assert handler.queue == "ingestion"


@dataclass
class HandlerThatDoesNotRetry:
    """What FlexMeasures' AutomationHandler had before its automations could retry."""

    type_id: str


@dataclass
class HandlerThatRetriesJobs(HandlerThatDoesNotRetry):
    safe_to_retry: bool = False


@dataclass
class HandlerThatRetries(HandlerThatRetriesJobs):
    safe_to_requeue: bool = False


@pytest.mark.parametrize(
    "handler_class, expected_settings",
    [
        (HandlerThatDoesNotRetry, {}),
        (HandlerThatRetriesJobs, {"safe_to_retry": True}),
        (HandlerThatRetries, {"safe_to_retry": True, "safe_to_requeue": True}),
    ],
)
def test_retry_settings_are_declared_if_flexmeasures_knows_them(
    handler_class, expected_settings
):
    """Older FlexMeasures releases would refuse a setting they do not know."""
    settings = utils.get_retry_settings(handler_class)

    assert settings == expected_settings
    handler_class(type_id="import", **settings)


@pytest.mark.parametrize(
    "type_id", ["entsoe-day-ahead-prices", "entsoe-day-ahead-generation"]
)
def test_imports_are_declared_safe_to_retry_and_to_queue_again(type_id):
    """FlexMeasures only retries the jobs of a plugin's type, and only queues its runs again, if the plugin declares that safe."""
    [handler] = [h for h in __automation_types__ if h.type_id == type_id]
    settings = utils.get_retry_settings(type(handler))
    if not settings:
        pytest.skip(
            "This FlexMeasures release does not retry the automations of plugins."
        )

    assert {name: getattr(handler, name) for name in settings} == settings


def test_a_moment_without_a_timezone_is_read_as_utc(monkeypatch):
    """Otherwise the timezone of the machine would decide which day is today."""
    monkeypatch.setenv("TZ", "Pacific/Auckland")
    time.tzset()
    try:
        start, _ = utils.parse_from_and_to_dates(
            None,
            None,
            "Europe/Amsterdam",
            default_to="today",
            # 01:30 on the 24th in Amsterdam, but still the 23rd there if read as Auckland's time
            now=datetime(2026, 9, 23, 23, 30),
        )
    finally:
        monkeypatch.undo()
        time.tzset()

    assert start == pd.Timestamp("2026-09-24", tz="Europe/Amsterdam")


@pytest.mark.parametrize("importer", ["prices", "generation"])
def test_a_retry_after_midnight_imports_the_day_the_first_attempt_was_for(
    monkeypatch, importer
):
    """A failed job is retried as the same job, so "tomorrow" keeps counting from when that job was first queued."""
    # 23:30 on the 23rd in Amsterdam, while the retry runs whenever this test does
    job = SimpleNamespace(created_at=datetime(2026, 9, 23, 21, 30))
    monkeypatch.setattr(utils, "get_current_job", lambda: job)
    module = import_module(f"flexmeasures_entsoe.{importer}.automation")
    ranges = []

    class StopHere(Exception):
        pass

    def start_import_log(import_type, from_time, until_time, *args):
        ranges.append((from_time, until_time))
        raise StopHere

    monkeypatch.setattr(module, "create_entsoe_client", lambda: None)
    monkeypatch.setattr(module, "start_import_log", start_import_log)
    generator_class = {
        "prices": "EntsoeDayAheadPriceImporter",
        "generation": "EntsoeDayAheadGenerationImporter",
    }[importer]
    generator = object.__new__(getattr(module, generator_class))
    generator._config = {
        "sensor": FakeSensor(),
        "sensors": {"scheduled_generation": FakeSensor()},
        "country_code": "NL",
        "country_timezone": "Europe/Amsterdam",
    }

    with pytest.raises(StopHere):
        generator._compute(import_range="tomorrow")

    assert ranges == [
        (
            pd.Timestamp("2026-09-24", tz="Europe/Amsterdam"),
            pd.Timestamp("2026-09-25", tz="Europe/Amsterdam"),
        )
    ]


def test_automation_fields_use_wire_safe_names():
    config_fields = EntsoeDayAheadPriceConfigSchema().fields
    parameter_fields = EntsoeDayAheadPriceParametersSchema().fields

    assert config_fields["country_code"].data_key == "country-code"
    assert config_fields["country_timezone"].data_key == "country-timezone"
    assert parameter_fields["import_range"].data_key == "import-range"
    assert (
        parameter_fields["fail_on_incomplete_data"].data_key
        == "fail-on-incomplete-data"
    )


def test_automation_parameter_defaults_and_validation():
    schema = EntsoeDayAheadPriceParametersSchema()

    assert schema.load({}) == {
        "import_range": "today-and-tomorrow",
        "fail_on_incomplete_data": False,
    }
    with pytest.raises(ValidationError):
        schema.load({"import-range": "next-week"})


def test_compute_queries_prices_and_returns_declared_sensor(monkeypatch):
    index = pd.date_range("2026-09-24", periods=4, freq="15min", tz="Europe/Amsterdam")
    prices = pd.Series([80.0, 81.0, 82.0, 83.0], index=index)
    client, start, end = prepare_compute(monkeypatch, prices)
    generator = make_generator()

    results = generator._compute(import_range="tomorrow")

    assert client.calls == [("NL", start, end)]
    assert results == [{"sensor": generator._config["sensor"], "data": "beliefs"}]


def test_compute_rejects_incomplete_prices_in_strict_mode(monkeypatch):
    index = pd.date_range("2026-09-24", periods=3, freq="15min", tz="Europe/Amsterdam")
    prices = pd.Series([80.0, 81.0, 82.0], index=index)
    prepare_compute(monkeypatch, prices)

    with pytest.raises(ValueError, match="expected 4 periods but got 3"):
        make_generator()._compute(fail_on_incomplete_data=True)


def test_strict_mode_accepts_an_hourly_price_for_a_15_minute_sensor(monkeypatch):
    """Some zones publish hourly day-ahead prices; one hourly price covers the queried hour."""
    index = pd.date_range("2026-09-24", periods=1, freq="1h", tz="Europe/Amsterdam")
    prepare_compute(monkeypatch, pd.Series([80.0], index=index))

    results = make_generator()._compute(fail_on_incomplete_data=True)

    assert results[0]["data"] == "beliefs"


def test_compute_leaves_out_the_price_at_the_end_of_the_period(monkeypatch):
    """entsoe-py includes the end of the queried period, which the import excludes."""
    index = pd.date_range("2026-09-24", periods=5, freq="15min", tz="Europe/Amsterdam")
    prices = pd.Series([80.0, 81.0, 82.0, 83.0, 84.0], index=index)
    _, _, end = prepare_compute(monkeypatch, prices)
    converted = []
    monkeypatch.setattr(
        automation_module,
        "entsoe_series_to_beliefs",
        lambda series, *args: converted.append(series),
    )

    make_generator()._compute()

    assert converted[0].index[-1] == end - timedelta(minutes=15)
    assert len(converted[0]) == 4


def test_strict_mode_does_not_count_the_price_at_the_end_of_the_period(monkeypatch):
    index = pd.date_range("2026-09-24", periods=4, freq="15min", tz="Europe/Amsterdam")
    prices = pd.Series([80.0, 81.0, 82.0, 83.0], index=index).drop(index[1])
    prices.loc[index[-1] + pd.Timedelta(minutes=15)] = 84.0
    prepare_compute(monkeypatch, prices)

    with pytest.raises(ValueError, match="expected 4 periods but got 3"):
        make_generator()._compute(fail_on_incomplete_data=True)


@pytest.mark.parametrize(
    "configured_name, expected_name",
    [(None, "ENTSO-E"), ("ENTSO-E (test server)", "ENTSO-E (test server)")],
)
def test_automation_source_is_named_like_the_cli_source(configured_name, expected_name):
    """Moving a sensor from the CLI import to the automation keeps the name of the source its prices are recorded under."""
    app = Flask(__name__)
    app.config["FLEXMEASURES_DEFAULT_DATASOURCE"] = "FlexMeasures"
    if configured_name is not None:
        app.config["ENTSOE_DATA_SOURCE_NAME"] = configured_name

    with app.app_context():
        source_info = EntsoeDayAheadPriceImporter.get_data_source_info()

    assert source_info["source"] == expected_name
    # The model still tells the automation's source apart from the CLI's, which has none.
    assert source_info["model"] == "EntsoeDayAheadPriceImporter"
    assert source_info["source_type"] == "market"


@pytest.mark.parametrize("zone, hint", [("IT", "IT_NORD"), ("NL", None)])
def test_a_zone_without_prices_is_named_in_the_error(monkeypatch, zone, hint):
    """entsoe-py's own error says nothing at all."""
    client, _, _ = prepare_compute(monkeypatch, None)

    def query_day_ahead_prices(*args, **kwargs):
        raise NoMatchingDataError

    client.query_day_ahead_prices = query_day_ahead_prices
    generator = make_generator()
    generator._config["country_code"] = zone

    with pytest.raises(ValueError, match=f"no day-ahead prices for {zone} ") as exc:
        generator._compute()

    assert ("not a bidding zone" in str(exc.value)) == (hint is not None)
    assert hint is None or hint in str(exc.value)


def test_automation_source_belongs_to_the_entsoe_account_on_public_assets(monkeypatch):
    """The automation names the same account as the CLI import, for FlexMeasures to use when no organisation owns the asset."""
    account = object()
    monkeypatch.setattr(
        automation_module, "get_or_create_entsoe_account", lambda: account
    )

    assert object.__new__(EntsoeDayAheadPriceImporter).get_provider_account() is account
