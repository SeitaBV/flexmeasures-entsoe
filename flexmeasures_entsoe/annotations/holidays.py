"""Automation support for annotating a transmission zone with its public holidays.

ENTSO-E does not publish holidays, so these are computed by the workalendar package,
which FlexMeasures itself uses for `flexmeasures add holidays`.
"""

from datetime import date, datetime

import pandas as pd
import pytz
from flask import current_app
from flexmeasures.data.models.annotations import Annotation
from flexmeasures.data.models.data_sources import DataGenerator
from marshmallow import Schema, ValidationError, fields, validate, validates_schema
from workalendar.registry import registry

from ..prices.regressors import timezone_for
from .utils import annotate_asset, get_automation_asset

# Where ENTSO-E's code for a country differs from its ISO 3166-1 code.
ISO_CODES = {"UK": "GB", "NI": "GB"}


def get_calendar_class(country_code: str):
    """Return the workalendar class for an ENTSO-E country or bidding zone code, or None if there is none.

    A bidding zone's code starts with that of its country, such as NO_2 or DE_LU.
    A zone that spans several countries gets the holidays of the first.
    """
    iso_code = country_code.split("_")[0]
    return registry.get(ISO_CODES.get(iso_code, iso_code))


def list_holidays(country_code: str, years: list[int]) -> list[tuple[date, str]]:
    """List the date and name of each national public holiday in the given years."""
    calendar = get_calendar_class(country_code)()
    return [holiday for year in years for holiday in calendar.holidays(year)]


def day_bounds(day: date, timezone: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Return the local midnights at which the day starts and ends, also if the clock changes that day."""
    start = pd.Timestamp(day).tz_localize(timezone)
    return start, start + pd.DateOffset(days=1)


class HolidaysConfigSchema(Schema):
    country_code = fields.String(data_key="country-code", required=True)
    country_timezone = fields.String(
        data_key="country-timezone", load_default=None, allow_none=True
    )

    @validates_schema
    def validate_country_and_timezone(self, data, **kwargs):
        if get_calendar_class(data["country_code"]) is None:
            raise ValidationError(
                f"There is no holiday calendar for '{data['country_code']}'.",
                "country-code",
            )
        timezone = data.get("country_timezone")
        if timezone is None and timezone_for(data["country_code"]) is None:
            raise ValidationError(
                f"The timezone of '{data['country_code']}' is unknown, so please specify it.",
                "country-timezone",
            )
        if timezone is not None and timezone not in pytz.all_timezones_set:
            raise ValidationError(f"Unknown timezone '{timezone}'.", "country-timezone")


class HolidaysParametersSchema(Schema):
    years_ahead = fields.Integer(
        data_key="years-ahead", load_default=1, validate=validate.Range(min=0, max=10)
    )


class HolidayAnnotator(DataGenerator):
    """Annotate the automation's asset with the public holidays of this year and the next.

    Only holidays that are missing are added, whoever added the others,
    so it is fine to run this often, and on an asset that got its holidays from `flexmeasures add holidays`.
    """

    __data_generator_base__ = "annotator"
    __version__ = "0.1"
    _config_schema = HolidaysConfigSchema()
    _parameters_schema = HolidaysParametersSchema()

    @classmethod
    def get_data_source_info(cls) -> dict:
        """Name the source after the package that computes the holidays, as `flexmeasures add holidays` does."""
        source_info = super().get_data_source_info()
        source_info["source"] = "workalendar"
        return source_info

    def _compute(self, years_ahead: int = 1) -> list[dict]:
        asset = get_automation_asset()
        country_code = self._config["country_code"]
        # The configuration was only accepted if the timezone is known.
        timezone = str(
            self._config.get("country_timezone") or timezone_for(country_code)
        )
        this_year = datetime.now(pytz.timezone(timezone)).year
        years = list(range(this_year, this_year + years_ahead + 1))
        recorded = {
            (annotation.start, annotation.content)
            for annotation in asset.search_annotations(
                annotations_after=day_bounds(date(years[0], 1, 1), timezone)[0],
                annotations_before=day_bounds(date(years[-1], 12, 31), timezone)[1],
                annotation_type="holiday",
            )
        }
        added = 0
        for day, name in list_holidays(country_code, years):
            start, end = day_bounds(day, timezone)
            if (start, name) in recorded:
                continue
            # Like `flexmeasures add holidays`, record no belief time:
            # holidays are known long in advance, so forecasts of the past may use them, too.
            annotate_asset(
                asset,
                Annotation(
                    content=name,
                    start=start,
                    end=end,
                    source=self.data_source,
                    type="holiday",
                ),
            )
            added += 1
        current_app.logger.info(
            f"Added {added} holidays for {country_code} in {years[0]}-{years[-1]} to asset {asset.id}."
        )
        # There is no sensor data to save.
        return []
