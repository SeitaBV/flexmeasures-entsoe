"""Importing into daily sensors, whose resolution is a calendar day from timely-beliefs 6 on."""

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest
from flask import Flask

pytest.importorskip("flexmeasures.data.automations")
NominalDuration = pytest.importorskip(
    "timely_beliefs.nominal_duration", reason="needs timely-beliefs 6"
).NominalDuration

from flexmeasures_entsoe.generation import automation as generation  # noqa: E402
from flexmeasures_entsoe.prices import automation as pricing  # noqa: E402
from flexmeasures_entsoe.utils import resample_if_needed  # noqa: E402

AMS = "Europe/Amsterdam"
# On this day, the clocks go forward, so it has 23 hours.
SHORT_DAY = pd.Timestamp("2027-03-28", tz=AMS)
END = SHORT_DAY + pd.DateOffset(days=2)


class FakeSensor:
    id = 1
    name = "Daily values"
    timezone = AMS

    def __init__(self, resolution=NominalDuration(days=1)):
        self.event_resolution = resolution


@pytest.fixture(autouse=True)
def app_context():
    with Flask(__name__).app_context():
        yield


def series(freq, start=SHORT_DAY, end=END):
    """Values that count up, from 0 on the first day and from 100 on the second."""
    index = pd.date_range(start, end, freq=freq, inclusive="left")
    first_day = index.normalize() == SHORT_DAY
    hours = index.hour.to_numpy(dtype=float)
    return pd.Series(hours + 100 * ~first_day, index=index)


@pytest.mark.parametrize("freq", ["15min", "1h"])
@pytest.mark.parametrize("tz", [AMS, "UTC"])
def test_each_day_gets_the_mean_of_its_hours(freq, tz):
    daily = resample_if_needed(series(freq).tz_convert(tz), FakeSensor())

    assert list(daily.index) == [SHORT_DAY, SHORT_DAY + pd.DateOffset(days=1)]
    # The short day skips the hour from 2 to 3.
    assert daily.tolist() == pytest.approx([(sum(range(24)) - 2) / 23, 111.5])


def test_a_day_that_switches_to_15_minutes_weighs_each_hour_equally():
    noon = SHORT_DAY + pd.DateOffset(days=1, hours=12)
    mixed = pd.concat([series("1h", end=noon), series("15min", start=noon)])
    daily = resample_if_needed(mixed, FakeSensor())
    assert daily.iloc[1] == pytest.approx(111.5)


@pytest.mark.parametrize(
    "resolution",
    [NominalDuration(months=1), NominalDuration(days=7), timedelta(days=2)],
)
def test_a_sensor_that_records_per_more_than_a_day_is_refused(resolution):
    with pytest.raises(ValueError, match="Use a resolution of a day or shorter"):
        resample_if_needed(series("1h"), FakeSensor(resolution))


@pytest.fixture(params=["prices", "generation"])
def importer(request, monkeypatch):
    """Run an importer for a daily sensor on the given ENTSO-E data, returning the series it would record."""
    module = pricing if request.param == "prices" else generation

    def run(data):
        class FakeClient:
            def query_day_ahead_prices(self, *args, **kwargs):
                return data

            query_generation_forecast = query_day_ahead_prices

        for name, replacement in {
            "parse_from_and_to_dates": lambda *args, **kwargs: (SHORT_DAY, END),
            "create_entsoe_client": FakeClient,
            "start_import_log": lambda *args: (
                Flask(__name__).logger,
                datetime(2027, 3, 27, 18, tzinfo=timezone.utc),
            ),
            "entsoe_series_to_beliefs": lambda values, *args: values,
        }.items():
            monkeypatch.setattr(module, name, replacement)
        config = {"country_code": "NL", "country_timezone": AMS}
        if module is pricing:
            generator = object.__new__(pricing.EntsoeDayAheadPriceImporter)
            config["sensor"] = FakeSensor()
        else:
            generator = object.__new__(generation.EntsoeDayAheadGenerationImporter)
            config["sensors"] = {"scheduled_generation": FakeSensor()}
        generator._config = config
        generator._data_source = "automation source"
        return generator._compute(
            import_range="today-and-tomorrow", fail_on_incomplete_data=True
        )[0]["data"]

    return run


def test_importing_two_days_across_a_clock_change(importer):
    assert len(importer(series("1h"))) == 2


def test_incomplete_days_are_refused(importer):
    with pytest.raises(ValueError, match="expected 47 periods but got 46"):
        importer(series("1h", end=END - timedelta(hours=1)))
