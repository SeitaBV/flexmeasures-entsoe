"""Registration, schema and compute tests for the ENTSO-E day-ahead generation automation."""

from datetime import datetime, timedelta, timezone

from marshmallow import ValidationError
from flask import Flask
import pandas as pd
import pytest

pytest.importorskip("flexmeasures.data.automations")

from flexmeasures_entsoe import __automation_types__  # noqa: E402
from flexmeasures_entsoe.generation.automation import (  # noqa: E402
    EntsoeDayAheadGenerationImporter,
    EntsoeDayAheadGenerationParametersSchema,
    EntsoeDayAheadGenerationSensorsSchema,
)
from flexmeasures_entsoe.generation import automation as automation_module  # noqa: E402


class FakeSensor:
    def __init__(self, id, name, resolution):
        self.id = id
        self.name = name
        self.event_resolution = resolution


SENSORS = {
    "scheduled_generation": FakeSensor(
        1, "Scheduled generation", timedelta(minutes=15)
    ),
    "solar": FakeSensor(2, "Solar", timedelta(hours=1)),
    "wind_onshore": FakeSensor(3, "Wind Onshore", timedelta(hours=1)),
    "wind_offshore": FakeSensor(4, "Wind Offshore", timedelta(hours=1)),
    "co2_intensity": FakeSensor(5, "CO₂ intensity", timedelta(minutes=15)),
}


class FakeLog:
    def info(self, *args):
        pass

    def debug(self, *args):
        pass


class FakeClient:
    def __init__(self, scheduled, green):
        self.scheduled = scheduled
        self.green = green
        self.calls = []

    def query_generation_forecast(self, country_code, start, end):
        self.calls.append("scheduled")
        return self.scheduled

    def query_wind_and_solar_forecast(self, country_code, start, end, psr_type=None):
        self.calls.append("green")
        return self.green


START = pd.Timestamp("2026-09-24", tz="Europe/Amsterdam")
END = START + pd.Timedelta(hours=1)


def quarter_hours(values, periods=4):
    index = pd.date_range(START, periods=periods, freq="15min")
    return pd.Series(values, index=index)


def green_forecast(solar=10.0, onshore=20.0, offshore=30.0):
    index = pd.date_range(START, periods=1, freq="1h")
    return pd.DataFrame(
        {"Solar": [solar], "Wind Onshore": [onshore], "Wind Offshore": [offshore]},
        index=index,
    )


def make_generator(*outputs):
    generator = object.__new__(EntsoeDayAheadGenerationImporter)
    generator._config = {
        "sensors": {output: SENSORS[output] for output in outputs},
        "country_code": "NL",
        "country_timezone": "Europe/Amsterdam",
    }
    generator._data_source = "automation source"
    return generator


@pytest.fixture
def converted(monkeypatch):
    """Patch out ENTSO-E and the database, and collect the series handed over for each sensor."""
    collected = {}
    monkeypatch.setattr(
        automation_module,
        "parse_from_and_to_dates",
        lambda *args, **kwargs: (START, END),
    )
    monkeypatch.setattr(
        automation_module,
        "start_import_log",
        lambda *args: (FakeLog(), datetime(2026, 9, 23, 18, tzinfo=timezone.utc)),
    )
    monkeypatch.setattr(
        automation_module, "resample_if_needed", lambda series, sensor: series
    )
    monkeypatch.setattr(
        automation_module,
        "entsoe_series_to_beliefs",
        lambda series, sensor, *args: collected.setdefault(sensor.name, series),
    )
    # The CO₂ derivation logs through the app.
    with Flask(__name__).app_context():
        yield collected


def use_client(monkeypatch, scheduled=None, green=None):
    client = FakeClient(
        quarter_hours([100.0, 110.0, 120.0, 130.0]) if scheduled is None else scheduled,
        green_forecast() if green is None else green,
    )
    monkeypatch.setattr(automation_module, "create_entsoe_client", lambda: client)
    return client


def test_day_ahead_generation_automation_registration():
    handler = next(
        handler
        for handler in __automation_types__
        if handler.type_id == "entsoe-day-ahead-generation"
    )

    assert handler.display_name == "ENTSO-E day-ahead generation"
    assert handler.generator_class is EntsoeDayAheadGenerationImporter
    assert handler.queue == "ingestion"


def test_sensors_use_wire_safe_names():
    fields = EntsoeDayAheadGenerationSensorsSchema().fields

    assert fields["scheduled_generation"].data_key == "scheduled-generation"
    assert fields["wind_onshore"].data_key == "wind-onshore"
    assert fields["wind_offshore"].data_key == "wind-offshore"
    assert fields["co2_intensity"].data_key == "co2-intensity"


def test_config_needs_at_least_one_sensor():
    with pytest.raises(ValidationError, match="at least one sensor"):
        EntsoeDayAheadGenerationSensorsSchema().load({})


def test_parameter_defaults_and_validation():
    schema = EntsoeDayAheadGenerationParametersSchema()

    assert schema.load({}) == {
        "import_range": "today-and-tomorrow",
        "fail_on_incomplete_data": False,
    }
    with pytest.raises(ValidationError):
        schema.load({"import-range": "next-week"})


def test_output_sensors_are_the_configured_sensors():
    generator = make_generator("solar", "co2_intensity")

    generator._resolve_sensors = lambda *values: list(values)

    assert generator.output_sensors == [SENSORS["solar"], SENSORS["co2_intensity"]]


def test_only_the_series_for_configured_sensors_are_queried(monkeypatch, converted):
    client = use_client(monkeypatch)

    results = make_generator("solar")._compute()

    assert client.calls == ["green"]
    assert [result["sensor"] for result in results] == [SENSORS["solar"]]
    assert converted["Solar"].tolist() == [10.0]


def test_scheduled_generation_alone_skips_the_green_query(monkeypatch, converted):
    client = use_client(monkeypatch)

    make_generator("scheduled_generation")._compute()

    assert client.calls == ["scheduled"]
    assert converted["Scheduled generation"].tolist() == [100.0, 110.0, 120.0, 130.0]


def test_scheduled_generation_is_picked_from_a_frame_with_consumption(
    monkeypatch, converted
):
    """When a zone also publishes scheduled consumption, entsoe-py puts it in the first column."""
    generation = quarter_hours([100.0, 110.0, 120.0, 130.0])
    frame = pd.DataFrame(
        {"Scheduled Consumption": [5.0] * 4, "Scheduled Aggregated": generation},
        index=generation.index,
    )
    use_client(monkeypatch, scheduled=frame)

    make_generator("scheduled_generation")._compute()

    assert converted["Scheduled generation"].tolist() == [100.0, 110.0, 120.0, 130.0]


def test_co2_intensity_is_derived_from_both_queries(monkeypatch, converted):
    client = use_client(monkeypatch)

    results = make_generator("co2_intensity")._compute()

    assert client.calls == ["scheduled", "green"]
    assert [result["sensor"] for result in results] == [SENSORS["co2_intensity"]]
    intensity = converted["CO₂ intensity"]
    # The hourly green forecast fills each quarter-hour, so every quarter-hour gets an intensity.
    assert len(intensity) == 4
    grey_factor = 0.598 * 464 + 0.045 * 652 + 0.0718 * 870
    green_kg = 10.0 * 44.5 / 1000.0 + 20.0 * 14 + 30.0 * 17
    expected = (100.0 * grey_factor + green_kg) / (100.0 + 60.0)
    assert intensity.iloc[0] == pytest.approx(expected)


def test_all_outputs_in_a_fixed_order(monkeypatch, converted):
    use_client(monkeypatch)

    results = make_generator(*reversed(list(SENSORS)))._compute()

    assert [result["sensor"] for result in results] == list(SENSORS.values())


def test_empty_result_is_refused(monkeypatch, converted):
    use_client(monkeypatch, scheduled=quarter_hours([], periods=0))

    with pytest.raises(ValueError, match="no day-ahead scheduled generation"):
        make_generator("scheduled_generation")._compute()


def test_missing_green_column_is_refused(monkeypatch, converted):
    use_client(monkeypatch, green=green_forecast().drop(columns="Wind Offshore"))

    with pytest.raises(ValueError, match="no Wind Offshore forecast"):
        make_generator("wind_offshore")._compute()


def test_hourly_wind_in_a_quarter_hourly_forecast_covers_the_whole_period(
    monkeypatch, converted
):
    """When solar comes in quarter-hours and wind in hours, entsoe-py leaves the wind empty in between."""
    index = pd.date_range(START, periods=4, freq="15min")
    hourly = pd.Series([20.0, None, None, None], index=index)
    use_client(
        monkeypatch,
        green=pd.DataFrame(
            {"Solar": 10.0, "Wind Onshore": hourly, "Wind Offshore": hourly},
            index=index,
        ),
    )
    quarter_hourly_wind = FakeSensor(3, "Wind Onshore", timedelta(minutes=15))
    generator = make_generator()
    generator._config["sensors"] = {"wind_onshore": quarter_hourly_wind}

    generator._compute(fail_on_incomplete_data=True)

    assert converted["Wind Onshore"].tolist() == [20.0]


def test_an_empty_green_column_is_refused(monkeypatch, converted):
    index = pd.date_range(START, periods=4, freq="15min")
    use_client(
        monkeypatch,
        green=pd.DataFrame(
            {"Solar": 10.0, "Wind Onshore": 20.0, "Wind Offshore": None},
            index=index,
        ),
    )

    with pytest.raises(ValueError, match="no Wind Offshore forecast"):
        make_generator("wind_offshore")._compute()


def test_co2_intensity_follows_quarter_hourly_green_with_hourly_scheduled_generation(
    monkeypatch, converted
):
    """Zones such as DK_1 publish hourly scheduled generation next to a quarter-hourly wind & solar forecast."""
    index = pd.date_range(START, periods=4, freq="15min")
    use_client(
        monkeypatch,
        scheduled=pd.Series([100.0], index=pd.date_range(START, periods=1, freq="1h")),
        green=pd.DataFrame(
            {
                "Solar": [10.0, 20.0, 30.0, 40.0],
                "Wind Onshore": 20.0,
                "Wind Offshore": 30.0,
            },
            index=index,
        ),
    )

    make_generator("co2_intensity")._compute()

    grey_factor = 0.598 * 464 + 0.045 * 652 + 0.0718 * 870
    intensity = converted["CO₂ intensity"]
    assert intensity.index.tolist() == index.tolist()
    for solar, value in zip([10.0, 20.0, 30.0, 40.0], intensity):
        green_kg = solar * 44.5 / 1000.0 + 20.0 * 14 + 30.0 * 17
        assert value == pytest.approx(
            (100.0 * grey_factor + green_kg) / (100.0 + solar + 50.0)
        )


def test_co2_intensity_leaves_a_missing_scheduled_hour_out(monkeypatch, converted):
    """Spreading each hour over its own quarter-hours must not fill a missing hour, as a forward fill would."""
    until = START + pd.Timedelta(hours=3)
    monkeypatch.setattr(
        automation_module,
        "parse_from_and_to_dates",
        lambda *args, **kwargs: (START, until),
    )
    hours = pd.date_range(START, periods=3, freq="1h")
    use_client(
        monkeypatch,
        scheduled=pd.Series([100.0, 100.0], index=hours[[0, 2]]),
        green=pd.DataFrame(
            {"Solar": 10.0, "Wind Onshore": 20.0, "Wind Offshore": 30.0},
            index=pd.date_range(START, until, freq="15min", inclusive="left"),
        ),
    )

    make_generator("co2_intensity")._compute()

    intensity = converted["CO₂ intensity"]
    assert len(intensity) == 8
    assert not any(hours[1] <= t < hours[2] for t in intensity.index)


def test_co2_intensity_counts_a_missing_green_column_as_zero(monkeypatch, converted):
    """Zones without offshore wind, such as AT and ES, leave that column out."""
    use_client(monkeypatch, green=green_forecast().drop(columns="Wind Offshore"))

    make_generator("co2_intensity")._compute()

    grey_factor = 0.598 * 464 + 0.045 * 652 + 0.0718 * 870
    green_kg = 10.0 * 44.5 / 1000.0 + 20.0 * 14
    expected = (100.0 * grey_factor + green_kg) / (100.0 + 30.0)
    assert converted["CO₂ intensity"].iloc[0] == pytest.approx(expected)


def test_data_at_the_end_of_the_period_is_left_out(monkeypatch, converted):
    """entsoe-py includes the end of the queried period, which the import excludes."""
    use_client(
        monkeypatch, scheduled=quarter_hours([1.0, 2.0, 3.0, 4.0, 5.0], periods=5)
    )

    make_generator("scheduled_generation")._compute()

    assert converted["Scheduled generation"].index[-1] == END - timedelta(minutes=15)


def test_strict_mode_refuses_incomplete_data(monkeypatch, converted):
    use_client(monkeypatch, scheduled=quarter_hours([1.0, 2.0, 3.0], periods=3))

    with pytest.raises(ValueError, match="expected 4 periods but got 3"):
        make_generator("scheduled_generation")._compute(fail_on_incomplete_data=True)


def test_strict_mode_accepts_hourly_green_data(monkeypatch, converted):
    use_client(monkeypatch)

    results = make_generator("solar")._compute(fail_on_incomplete_data=True)

    assert len(results) == 1


def test_automation_source_is_named_like_the_cli_source():
    app = Flask(__name__)
    app.config["FLEXMEASURES_DEFAULT_DATASOURCE"] = "FlexMeasures"

    with app.app_context():
        source_info = EntsoeDayAheadGenerationImporter.get_data_source_info()

    assert source_info["source"] == "ENTSO-E"
    assert source_info["model"] == "EntsoeDayAheadGenerationImporter"
    assert source_info["source_type"] == "market"


def test_automation_source_belongs_to_the_entsoe_account_on_public_assets(monkeypatch):
    """The automation names the same account as the CLI import, for FlexMeasures to use when no organisation owns the asset."""
    account = object()
    monkeypatch.setattr(
        automation_module, "get_or_create_entsoe_account", lambda: account
    )

    assert (
        object.__new__(EntsoeDayAheadGenerationImporter).get_provider_account()
        is account
    )
