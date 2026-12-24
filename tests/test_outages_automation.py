"""Tests for the automation that annotates an asset with outages.

Only the HTTP call and the database are replaced, so the documents go through entsoe-py's own parser.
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
from flexmeasures_entsoe.annotations import outages as module  # noqa: E402
from flexmeasures_entsoe.annotations.outages import (  # noqa: E402
    EntsoeOutageAnnotator,
    OutagesConfigSchema,
    OutagesParametersSchema,
)

from .outage_documents import make_document, serve  # noqa: E402

TODAY = pd.Timestamp.now(tz="Europe/Brussels").normalize()


def day(n) -> pd.Timestamp:
    return TODAY + pd.DateOffset(days=n)


@pytest.fixture
def annotations(monkeypatch):
    """The annotations on the automation's asset."""
    annotations = []

    def get_latest(asset, keys):
        return {
            key: annotation
            for annotation in sorted(annotations, key=lambda a: a.belief_time)
            for key in keys
            if annotation.content.endswith(f"[{key}]")
        }

    monkeypatch.setattr(module, "get_automation_asset", lambda: SimpleNamespace(id=7))
    monkeypatch.setattr(module, "Annotation", SimpleNamespace)
    monkeypatch.setattr(module, "annotate_asset", lambda _, a: annotations.append(a))
    monkeypatch.setattr(module, "get_latest_annotations", get_latest)
    app = Flask("test")
    app.config["ENTSOE_AUTH_TOKEN"] = "token"
    app.config["FLEXMEASURES_TIMEZONE"] = "Europe/Amsterdam"
    with app.app_context():
        yield annotations


@pytest.fixture
def run(monkeypatch, annotations):
    """Run the automation while ENTSO-E has the given documents."""

    def _run(*documents, sensor=None, requested=None, **parameters):
        monkeypatch.setattr(
            EntsoeRawClient, "_base_request", serve(documents, requested)
        )
        generator = object.__new__(EntsoeOutageAnnotator)
        generator._config = {
            **OutagesConfigSchema().load({"country-code": "BE"}),
            "sensor": sensor,
        }
        generator._data_source = "outage source"
        return generator._compute(**OutagesParametersSchema().load(parameters))

    return _run


def test_registration():
    handler = next(h for h in __automation_types__ if h.type_id == "entsoe-outages")

    assert handler.generator_class is EntsoeOutageAnnotator
    assert handler.queue == "ingestion"


def test_an_outage_is_annotated_as_of_its_publication(run, annotations):
    assert run(make_document("abc", day(2), day(4), published=day(-3))) == []

    (annotation,) = annotations
    assert (
        annotation.content
        == "Planned maintenance: DOEL 4 (Nuclear), up to 1000 MW unavailable [abc]"
    )
    assert (annotation.start, annotation.end) == (day(2), day(4))
    assert annotation.belief_time == day(-3)
    assert annotation.type == "label"


def test_an_unchanged_outage_is_not_added_again(run, annotations):
    run(make_document("abc", day(2), day(4), published=day(-3)))
    run(make_document("abc", day(2), day(4), published=day(-3)))
    # A new revision that changes nothing we record
    run(make_document("abc", day(2), day(4), published=day(-1), revision=2))

    assert len(annotations) == 1


def test_an_extended_outage_is_added_with_a_later_belief_time(run, annotations):
    run(make_document("abc", day(2), day(4), published=day(-3)))
    run(make_document("abc", day(2), day(6), published=day(-1), revision=2))

    first, second = annotations
    assert (first.end, first.belief_time) == (day(4), day(-3))
    assert (second.end, second.belief_time) == (day(6), day(-1))
    assert second.content == first.content


def test_a_change_that_is_undone_is_added_too(run, annotations):
    """The last annotation should be right, also if it repeats an earlier one."""
    run(make_document("abc", day(2), day(4), published=day(-3)))
    run(
        make_document("abc", day(2), day(4), day(-2), revision=2, available=500),
        # All revisions at once
        make_document("abc", day(2), day(4), day(-1), revision=3),
    )

    assert [a.content.split("up to ")[1][:4] for a in annotations] == [
        "1000",
        "500 ",
        "1000",
    ]


def test_an_older_revision_does_not_follow_a_newer_one(run, annotations):
    run(make_document("abc", day(2), day(6), published=day(-1), revision=2))
    run(make_document("abc", day(2), day(4), published=day(-3)))

    assert len(annotations) == 1


@pytest.mark.parametrize("status, word", [("A09", "Cancelled"), ("A13", "Withdrawn")])
def test_an_outage_that_is_off(run, annotations, status, word):
    run(make_document("abc", day(2), day(4), published=day(-3)))
    off = make_document("abc", day(2), day(3), day(-1), revision=2, status=status)
    run(off)
    run(off)

    _, annotation = annotations
    assert annotation.content == f"{word} planned maintenance: DOEL 4 (Nuclear) [abc]"
    assert (annotation.start, annotation.end) == (day(2), day(4))
    assert annotation.belief_time == day(-1)


def test_an_outage_that_was_never_recorded_is_not_reported_as_cancelled(
    run, annotations
):
    run(make_document("abc", day(2), day(4), day(-1), status="A09"))

    assert annotations == []


def test_small_outages_are_left_out_unless_they_were_larger(run, annotations):
    small = make_document("small", day(2), day(4), day(-3), available=950)
    run(small, make_document("abc", day(2), day(4), day(-3)))
    run(small, make_document("abc", day(2), day(4), day(-1), 2, available=950))

    assert ["[abc]" in a.content for a in annotations] == [True, True]
    assert "up to 50 MW" in annotations[-1].content

    run(small, **{"min-unavailable-mw": 50})
    assert "[small]" in annotations[-1].content


def test_periods_of_one_outage_make_one_annotation(run, annotations):
    """The unit is fully available again in the last part."""
    run(make_document("abc", day(2), day(5), day(-3), available=[600, 200, 1000]))

    (annotation,) = annotations
    assert "up to 800 MW" in annotation.content
    assert (annotation.start, annotation.end) == (day(2), day(4))


def test_the_period_and_every_status_are_queried(run, annotations):
    requested = []
    run(requested=requested)

    assert annotations == []
    assert [params["docStatus"] for params, *_ in requested] == ["A05", "A09", "A13"]
    assert {(start, end) for _, start, end in requested} == {(day(-7), day(30))}


def test_the_sensor_gets_the_capacity_that_is_unavailable(run, monkeypatch):
    """Superseded revisions and cancelled outages don't count."""
    belief_times = []

    def make_beliefs(series, source, sensor, belief_time):
        belief_times.append(belief_time)
        return series

    monkeypatch.setattr(module, "BeliefsDataFrame", make_beliefs)
    sensor = SimpleNamespace(id=1, name="s", event_resolution=timedelta(hours=1))
    ((result),) = run(
        make_document("a", day(1), day(2), day(-3)),
        make_document("a", day(1), day(3), day(-2), revision=2, available=400),
        make_document("b", day(1), day(3), day(-3)),
        make_document("b", day(1), day(3), day(-2), revision=2, status="A09"),
        make_document("c", day(2), day(3), day(-3), available=970),
        sensor=sensor,
        **{"days-ahead": 4},
    )

    assert result["sensor"] is sensor
    daily = result["data"].groupby(result["data"].index.normalize()).agg(["min", "max"])
    assert daily.index[0] == day(1)
    assert daily["max"].tolist() == [600, 630, 0]
    assert daily["min"].tolist() == [600, 630, 0]
    # Not the evening before, or a change after that would be a second belief at the same time
    assert abs(belief_times[0] - pd.Timestamp.now(tz="UTC")) < pd.Timedelta(minutes=5)


@pytest.mark.parametrize(
    "config, field",
    [
        ({}, "country-code"),
        ({"country-code": "XX"}, "country-code"),
        ({"country-code": "BE", "country-timezone": "Belgium"}, "country-timezone"),
    ],
)
def test_invalid_configuration_is_refused(config, field):
    with pytest.raises(ValidationError) as exc:
        OutagesConfigSchema().load(config)

    assert field in exc.value.messages
