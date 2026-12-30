"""Tests for the command that sets up a transmission zone with its automations."""

import sys
from datetime import timedelta
from types import SimpleNamespace

import click
import pytest
from flask import Flask
from redis.exceptions import ConnectionError as RedisConnectionError

pytest.importorskip("flexmeasures.data.automations")

from flexmeasures import Asset  # noqa: E402
from flexmeasures.data.models import automations as automation_models  # noqa: E402
from flexmeasures.data.services import automations as automation_services  # noqa: E402

from flexmeasures_entsoe import __automation_types__, zones  # noqa: E402

RUN_COMMAND = object()
# How this release of FlexMeasures stores that nobody chose graphs
NOT_CHOSEN: list | None = None if Asset.__table__.c.sensors_to_show.nullable else []


@pytest.fixture
def zone_setup(monkeypatch):
    """Record what the command creates and runs, in place of a database and a queue."""
    zone = SimpleNamespace(
        id=1,
        name="zone",
        latitude=None,
        longitude=None,
        sensors=[],
        sensors_to_show=NOT_CHOSEN,
    )
    recorded = SimpleNamespace(
        zone=zone, automations=[], sensors=[], runs=[], commits=0, timezone=None
    )

    def ensure_sensors(specifications, country_code, timezone):
        names = [name for name, *_ in specifications]
        recorded.sensors += names
        sensors = {}
        for name in names:
            sensors[name] = SimpleNamespace(id=100 + len(zone.sensors), name=name)
            zone.sensors.append(sensors[name])
        return sensors

    def create_automation(**kwargs):
        automation = SimpleNamespace(
            id=len(recorded.automations) + 1,
            active=True,
            type=kwargs.pop("automation_type"),
            **kwargs,
        )
        recorded.automations.append(automation)
        return automation, []

    class FakeQuery:
        def filter_by(self, asset_id, type):
            self.type = type
            return self

        def order_by(self, *args):
            return self

    def scalars(query):
        found = [a for a in recorded.automations if a.type == query.type]
        return SimpleNamespace(first=lambda: found[0] if found else None)

    def commit():
        recorded.commits += 1

    def run(ctx, command, automation):
        assert command is RUN_COMMAND
        assert recorded.commits, "Automations are run only once they are committed."
        recorded.runs.append(automation.type)

    def ensure_asset(country_code):
        zone.name = f"{country_code} transmission zone"
        return zone

    monkeypatch.setattr(zones, "ensure_transmission_zone_asset", ensure_asset)
    monkeypatch.setattr(zones, "ensure_sensors", ensure_sensors)
    monkeypatch.setattr(zones, "select", lambda model: FakeQuery())
    session = SimpleNamespace(scalars=scalars, commit=commit)
    monkeypatch.setattr(zones, "db", SimpleNamespace(session=session))
    monkeypatch.setattr(automation_models, "Automation", SimpleNamespace(id=None))
    monkeypatch.setattr(automation_services, "create_automation", create_automation)
    monkeypatch.setattr(click.Context, "invoke", run)
    # The real module can only be imported within an app.
    jobs = SimpleNamespace(
        fm_jobs=SimpleNamespace(commands={"run-automation": RUN_COMMAND})
    )
    monkeypatch.setitem(sys.modules, "flexmeasures.cli.jobs", jobs)
    return recorded


def add_zone(**options):
    """Call the command's function itself, as the command would, with its default options."""
    function = zones.add_zone.callback
    while hasattr(function, "__wrapped__"):
        function = function.__wrapped__
    with Flask("test").app_context(), click.Context(zones.add_zone) as ctx:
        function(ctx, **options)


def test_sets_up_active_automations_and_runs_them_once(zone_setup):
    add_zone(country_code="BE")

    prices, holidays = zone_setup.automations
    assert prices.type == "entsoe-day-ahead-prices"
    assert prices.config == {
        "country-code": "BE",
        "country-timezone": "Europe/Brussels",
        "sensor": 100,
    }
    assert holidays.type == "public-holidays"
    assert {a.timezone for a in zone_setup.automations} == {"Europe/Brussels"}
    assert zone_setup.sensors == ["Day-ahead prices"]
    assert zone_setup.runs == [prices.type, holidays.type]


def test_running_again_only_adds_what_is_missing(zone_setup, capsys):
    add_zone(country_code="BE")
    zone_setup.automations[0].active = False
    zone_setup.runs.clear()
    zone_setup.sensors.clear()

    add_zone(country_code="BE", with_generation=True)

    assert len(zone_setup.automations) == 3
    generation = zone_setup.automations[-1]
    assert generation.type == "entsoe-day-ahead-generation"
    assert set(generation.config["sensors"]) == set(zones.GENERATION_OUTPUTS)
    assert zone_setup.runs == [generation.type]
    # The price sensor may have another name by now, so it isn't created again
    assert "Day-ahead prices" not in zone_setup.sensors
    # Someone deactivated the price import, so it stays that way, but is mentioned
    assert not zone_setup.automations[0].active
    assert "which is inactive" in capsys.readouterr().out


def test_no_run_now(zone_setup):
    add_zone(country_code="BE", run_now=False)

    assert len(zone_setup.automations) == 2
    assert zone_setup.runs == []


@pytest.mark.parametrize(
    "error", [click.Abort(), RedisConnectionError("Connection refused")]
)
def test_a_failed_first_run_does_not_stop_the_others(
    zone_setup, monkeypatch, capsys, error
):
    def fail(ctx, command, automation):
        zone_setup.runs.append(automation.type)
        raise error

    monkeypatch.setattr(click.Context, "invoke", fail)

    add_zone(country_code="BE")

    assert len(zone_setup.runs) == 2
    output = capsys.readouterr().out
    assert "run-automation --automation 1" in output
    assert "run-automation --automation 2" in output


def test_a_zone_without_holiday_calendar_gets_the_rest(zone_setup, capsys):
    add_zone(country_code="XK", run_now=False)

    assert [a.type for a in zone_setup.automations] == ["entsoe-day-ahead-prices"]
    assert "no holiday calendar" in capsys.readouterr().out


def test_an_unknown_zone_is_refused_before_anything_is_created(zone_setup):
    with pytest.raises(click.UsageError, match="'XX'"):
        add_zone(country_code="XX")

    assert zone_setup.automations == []
    assert zone_setup.commits == 0


@pytest.mark.parametrize(
    "spec", [zones.PRICES, zones.GENERATION, zones.OUTAGES, zones.HOLIDAYS]
)
def test_configurations_name_only_fields_that_the_automation_type_has(spec):
    handler = next(h for h in __automation_types__ if h.type_id == spec.type_id)
    names = [name for name, *_ in spec.sensor_specifications]
    config = spec.configure({name: SimpleNamespace(id=1) for name in names})

    known = {
        f.data_key or n
        for n, f in handler.generator_class._config_schema.fields.items()
    }
    assert set(config) <= known
    assert all(isinstance(r, timedelta) for _, _, r, _ in spec.sensor_specifications)


def test_the_asset_is_located_in_the_zone(zone_setup):
    add_zone(country_code="BE")

    assert 49.5 < zone_setup.zone.latitude < 51.5
    assert 2.5 < zone_setup.zone.longitude < 6.4


def test_an_existing_location_is_kept(zone_setup):
    zone_setup.zone.latitude, zone_setup.zone.longitude = 50.0, 5.0

    add_zone(country_code="BE")

    assert (zone_setup.zone.latitude, zone_setup.zone.longitude) == (50.0, 5.0)


@pytest.mark.parametrize("country, zone", [("IT", "IT_NORD"), ("DE", "DE_LU")])
def test_a_country_that_is_not_a_bidding_zone_is_refused(zone_setup, country, zone):
    with pytest.raises(click.UsageError, match=f"not a bidding zone.*{zone}"):
        add_zone(country_code=country)

    assert zone_setup.automations == []
    assert zone_setup.commits == 0

    add_zone(country_code=zone)
    assert len(zone_setup.automations) == 2


def test_every_outage_output_has_a_sensor():
    from flexmeasures_entsoe.outages.automation import OUTPUTS

    sensor_names = {name for name, *_ in zones.OUTAGES.sensor_specifications}
    assert set(zones.OUTAGE_OUTPUTS) == set(OUTPUTS)
    assert set(zones.OUTAGE_OUTPUTS.values()) == sensor_names


def graphs_of(zone) -> dict:
    """The names of the sensors in each graph, by title."""
    names = {sensor.id: sensor.name for sensor in zone.sensors}
    return {
        graph["title"]: [names[i] for plot in graph["plots"] for i in plot["sensors"]]
        for graph in zone.sensors_to_show
    }


def test_the_sensors_are_shown_in_graphs(zone_setup):
    add_zone(country_code="BE", with_generation=True, with_outages=True)

    assert graphs_of(zone_setup.zone) == {
        "Day-ahead prices": ["Day-ahead prices"],
        "Day-ahead generation forecasts": [
            "Scheduled generation",
            "Solar",
            "Wind Onshore",
            "Wind Offshore",
        ],
        "CO₂ intensity": ["CO₂ intensity"],
        "Unavailable generation capacity": [
            "Generation outages",
            "Planned generation outages",
            "Unplanned generation outages",
        ],
    }


def test_a_zone_set_up_before_gets_graphs_when_running_again(zone_setup):
    add_zone(country_code="BE")
    zone_setup.zone.sensors_to_show = NOT_CHOSEN

    add_zone(country_code="BE")

    assert list(graphs_of(zone_setup.zone)) == ["Day-ahead prices"]


def test_chosen_graphs_are_kept(zone_setup):
    """Only graphs for new automations are added, so the price graph that was removed doesn't come back."""
    add_zone(country_code="BE")
    chosen = {"title": "Mine", "plots": [{"sensor": 7}]}
    zone_setup.zone.sensors_to_show = [chosen]

    add_zone(country_code="BE")
    assert zone_setup.zone.sensors_to_show == [chosen]

    add_zone(country_code="BE", with_generation=True)
    assert zone_setup.zone.sensors_to_show[0] == chosen
    assert [graph["title"] for graph in zone_setup.zone.sensors_to_show] == [
        "Mine",
        "Day-ahead generation forecasts",
        "CO₂ intensity",
    ]


@pytest.mark.skipif(
    NOT_CHOSEN is not None, reason="This release cannot store a choice for no graphs"
)
def test_a_choice_for_no_graphs_is_kept(zone_setup):
    zone_setup.zone.sensors_to_show = []

    add_zone(country_code="BE")

    assert zone_setup.zone.sensors_to_show == []


def test_a_sensor_that_is_already_shown_gets_no_second_graph(zone_setup):
    price_sensor = SimpleNamespace(id=100, name="Day-ahead prices")
    zone_setup.zone.sensors.append(price_sensor)
    zone_setup.zone.sensors_to_show = [[100, 7]]

    zones.set_up_graphs(zone_setup.zone, [zones.PRICES])

    assert zone_setup.zone.sensors_to_show == [[100, 7]]


@pytest.mark.parametrize("spec", zones.AUTOMATIONS)
def test_every_sensor_is_in_one_graph(spec):
    shown = [name for _, names in spec.graphs for name in names]

    assert sorted(shown) == sorted(name for name, *_ in spec.sensor_specifications)
