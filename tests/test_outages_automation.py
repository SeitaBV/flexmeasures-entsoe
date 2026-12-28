"""Tests for the automation that imports how much capacity is unavailable because of outages.

Only the HTTP call and the making of beliefs are replaced, so the documents go through entsoe-py's own parser.
"""

from datetime import timedelta
from types import SimpleNamespace

import pandas as pd
import pytest
from flask import Flask
from marshmallow import ValidationError

pytest.importorskip("flexmeasures.data.automations")

from entsoe import EntsoeRawClient  # noqa: E402

from flexmeasures_entsoe import __automation_types__  # noqa: E402
from flexmeasures_entsoe.outages import automation as module  # noqa: E402
from flexmeasures_entsoe.outages.automation import (  # noqa: E402
    OUTPUTS,
    EntsoeOutagesConfigSchema,
    EntsoeOutagesImporter,
    EntsoeOutagesParametersSchema,
)

from .outage_documents import make_document, serve  # noqa: E402

TODAY = pd.Timestamp.now(tz="Europe/Brussels").normalize()


def day(n) -> pd.Timestamp:
    return TODAY + pd.DateOffset(days=n)


@pytest.fixture
def run(monkeypatch):
    """Run the automation for 4 days while ENTSO-E has the given documents, returning the unavailable MW per day and output."""
    belief_times = []

    def make_beliefs(series, source, sensor, belief_time):
        belief_times.append(belief_time)
        return series

    def _run(*documents, outputs=tuple(OUTPUTS), requested=None):
        monkeypatch.setattr(
            EntsoeRawClient, "_base_request", serve(documents, requested)
        )
        generator = object.__new__(EntsoeOutagesImporter)
        generator._config = {
            "country_code": "BE",
            "country_timezone": "Europe/Brussels",
            "sensors": {
                output: SimpleNamespace(
                    name=output, event_resolution=timedelta(hours=1)
                )
                for output in outputs
            },
        }
        generator._data_source = "outage source"
        daily = {}
        for result in generator._compute(days_ahead=4):
            series = result["data"]
            assert series.index[0] == day(1)
            by_day = series.groupby(series.index.normalize())
            assert (by_day.min() == by_day.max()).all()
            daily[result["sensor"].name] = by_day.max().tolist()
        return daily

    _run.belief_times = belief_times
    monkeypatch.setattr(module, "BeliefsDataFrame", make_beliefs)
    app = Flask("test")
    app.config["ENTSOE_AUTH_TOKEN"] = "token"
    app.config["FLEXMEASURES_TIMEZONE"] = "Europe/Amsterdam"
    with app.app_context():
        yield _run


def test_registration():
    handler = next(h for h in __automation_types__ if h.type_id == "entsoe-outages")

    assert handler.generator_class is EntsoeOutagesImporter
    assert handler.queue == "ingestion"


def test_the_source_belongs_to_the_entsoe_account(monkeypatch):
    """Like the sources of the other automations that import from ENTSO-E."""
    account = object()
    monkeypatch.setattr(module, "get_or_create_entsoe_account", lambda: account)

    assert object.__new__(EntsoeOutagesImporter).get_provider_account() is account


def test_the_capacity_is_summed_by_kind_and_in_total(run):
    """Unit A has an outage of both kinds on the second day, which counts once in the total."""
    unavailable_mw = run(
        make_document("a", day(1), day(3), day(-3), unit="A"),
        make_document("b", day(2), day(4), day(-1), unit="A", kind="unplanned"),
        make_document("c", day(2), day(3), day(-1), unit="B", available=700),
    )

    assert unavailable_mw == {
        "planned": [1000, 1300, 0, 0],
        "unplanned": [0, 1000, 1000, 0],
        "total": [1000, 1300, 1000, 0],
    }


def test_the_belief_time_is_now(run):
    """Not the evening before, or a change after that would be a second belief at the same time."""
    run(make_document("a", day(1), day(3), day(-3)))

    assert len(run.belief_times) == 3
    for belief_time in run.belief_times:
        assert abs(belief_time - pd.Timestamp.now(tz="UTC")) < timedelta(minutes=5)


def test_only_the_latest_revision_counts(run):
    unavailable_mw = run(
        make_document("a", day(1), day(4), day(-3)),
        make_document("a", day(1), day(2), day(-2), revision=2, available=400),
        outputs=["total"],
    )

    assert unavailable_mw == {"total": [600, 0, 0, 0]}


@pytest.mark.parametrize("status", ["A09", "A13"])
@pytest.mark.parametrize("revision", [1, 2])
def test_an_outage_that_is_off_does_not_count(run, status, revision):
    """ENTSO-E can list an outage as withdrawn and as active at once."""
    unavailable_mw = run(
        make_document("a", day(1), day(4), day(-3)),
        make_document("a", day(1), day(4), day(-3), revision, status=status),
        make_document("b", day(1), day(2), day(-3), unit="B"),
        outputs=["total"],
    )

    assert unavailable_mw == {"total": [1000, 0, 0, 0]}


def test_periods_of_one_outage(run):
    unavailable_mw = run(
        make_document("a", day(1), day(4), day(-3), available=[600, 200, 1000]),
        outputs=["total"],
    )

    assert unavailable_mw == {"total": [400, 800, 0, 0]}


def test_no_outages_at_all(run):
    requested = []

    assert run(requested=requested) == {output: [0, 0, 0, 0] for output in OUTPUTS}

    assert [params["docStatus"] for params, *_ in requested] == ["A05", "A09", "A13"]
    assert {(start, end) for _, start, end in requested} == {(day(1), day(5))}


def test_at_least_one_sensor_is_needed():
    with pytest.raises(ValidationError, match="at least one sensor"):
        EntsoeOutagesConfigSchema().load({"sensors": {}})


def test_parameters():
    schema = EntsoeOutagesParametersSchema()

    assert schema.load({}) == {"days_ahead": 30}
    with pytest.raises(ValidationError):
        schema.load({"days-ahead": 0})
