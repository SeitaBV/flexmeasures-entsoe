"""Tests for the automation that annotates an asset with public holidays."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest
from flask import Flask
from marshmallow import ValidationError

pytest.importorskip("flexmeasures.data.automations")

from flexmeasures_entsoe import __automation_types__  # noqa: E402
from flexmeasures_entsoe.annotations import holidays as module  # noqa: E402
from flexmeasures_entsoe.annotations import utils  # noqa: E402
from flexmeasures_entsoe.annotations.holidays import (  # noqa: E402
    HolidayAnnotator,
    HolidaysConfigSchema,
    HolidaysParametersSchema,
    day_bounds,
    list_holidays,
)


class FakeAsset:
    """An asset that keeps its annotations in a list, and searches them as FlexMeasures does."""

    id = 7

    def __init__(self):
        self.annotations = []

    def search_annotations(self, annotations_after, annotations_before, **kwargs):
        return [
            a
            for a in self.annotations
            if a.end > annotations_after and a.start < annotations_before
        ]


@pytest.fixture
def asset(monkeypatch):
    asset = FakeAsset()
    monkeypatch.setattr(module, "get_automation_asset", lambda: asset)
    monkeypatch.setattr(module, "Annotation", SimpleNamespace)
    monkeypatch.setattr(
        module, "annotate_asset", lambda asset, a: asset.annotations.append(a)
    )
    with Flask("test").app_context():
        yield asset


def run(country_code="BE", **parameters):
    generator = object.__new__(HolidayAnnotator)
    generator._config = HolidaysConfigSchema().load({"country-code": country_code})
    generator._data_source = "holiday source"
    return generator._compute(**HolidaysParametersSchema().load(parameters))


def test_registration():
    handler = next(h for h in __automation_types__ if h.type_id == "public-holidays")

    assert handler.generator_class is HolidayAnnotator
    assert handler.queue == "ingestion"


def test_adds_the_holidays_of_this_year_and_the_next(asset):
    this_year = pd.Timestamp.now(tz="Europe/Brussels").year

    assert run() == []

    assert {a.start.year for a in asset.annotations} == {this_year, this_year + 1}
    national_day = next(
        a
        for a in asset.annotations
        if a.start == pd.Timestamp(this_year, 7, 21, tz="Europe/Brussels")
    )
    assert national_day.content == "National Day"
    assert national_day.type == "holiday"
    assert national_day.end == pd.Timestamp(this_year, 7, 22, tz="Europe/Brussels")


def test_a_second_run_adds_nothing(asset):
    run()
    n_holidays = len(asset.annotations)

    run()

    assert n_holidays > 0
    assert len(asset.annotations) == n_holidays


def test_only_missing_holidays_are_added(asset):
    """Whichever source recorded a holiday, such as `flexmeasures add holidays`, it is not added again."""
    run()
    n_holidays = len(asset.annotations)
    for annotation in asset.annotations:
        annotation.source = "another source"
    removed = asset.annotations.pop()

    run()

    assert len(asset.annotations) == n_holidays
    assert asset.annotations[-1].start == removed.start
    assert asset.annotations[-1].source == "holiday source"


def test_years_ahead(asset):
    this_year = pd.Timestamp.now(tz="Europe/Brussels").year

    run(**{"years-ahead": 0})

    assert {a.start.year for a in asset.annotations} == {this_year}


@pytest.mark.parametrize(
    "zone, country", [("DE_LU", "DE"), ("NO_2", "NO"), ("UK", "GB")]
)
def test_bidding_zones_get_the_holidays_of_their_country(zone, country):
    assert list_holidays(zone, [2027]) == list_holidays(country, [2027])


def test_a_holiday_on_which_the_clock_changes_lasts_until_midnight():
    """Easter Sunday of 2027 is a day of 23 hours."""
    start, end = day_bounds(date(2027, 3, 28), "Europe/Amsterdam")

    assert end == pd.Timestamp("2027-03-29", tz="Europe/Amsterdam")
    assert end - start == pd.Timedelta(hours=23)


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
        HolidaysConfigSchema().load(config)

    assert field in exc.value.messages


def test_the_asset_is_that_of_the_automation(monkeypatch):
    """The asset cannot be configured, or anyone allowed to define an automation could annotate any asset."""
    assert set(HolidaysConfigSchema().fields) == {"country_code", "country_timezone"}
    monkeypatch.setattr(
        utils, "get_current_job", lambda: SimpleNamespace(meta={"asset_id": 7})
    )
    session = SimpleNamespace(get=lambda model, asset_id: f"asset {asset_id}")
    monkeypatch.setattr(utils, "db", SimpleNamespace(session=session))
    assert utils.get_automation_asset() == "asset 7"

    monkeypatch.setattr(utils, "get_current_job", lambda: None)
    with pytest.raises(ValueError, match="job of an automation"):
        utils.get_automation_asset()
