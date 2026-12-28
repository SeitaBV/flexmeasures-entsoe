"""Automation support for importing how much generation capacity is unavailable because of outages."""

from __future__ import annotations

from datetime import datetime

import pandas as pd
import pytz
from entsoe.exceptions import NoMatchingDataError
from flask import current_app
from flexmeasures.data.models.data_sources import DataGenerator
from flexmeasures.data.schemas import SensorIdField
from marshmallow import Schema, ValidationError, fields, validate, validates_schema
from timely_beliefs import BeliefsDataFrame

from .. import DEFAULT_DATA_SOURCE_NAME
from ..prices.regressors import aggregate_outages_to_hourly_unavailable_mw
from ..utils import (
    create_entsoe_client,
    ensure_country_code_and_timezone,
    get_or_create_entsoe_account,
    resample_if_needed,
    start_import_log,
)

# Output names in the config, mapped to the kind of outage they count, as entsoe-py names it (None for every kind).
OUTPUTS = {
    "total": None,
    "planned": "Planned maintenance",
    "unplanned": "Unplanned outage",
}
ACTIVE = "Active"
# The statuses to query, with the code ENTSO-E uses for each
STATUSES = {ACTIVE: "A05", "Cancelled": "A09", "Withdrawn": "A13"}


def query_active_outages(
    client, country_code: str, start: pd.Timestamp, end: pd.Timestamp
) -> pd.DataFrame:
    """Get the outages that overlap the period, in their latest revision, without those that were cancelled or withdrawn.

    ENTSO-E can still list an outage as active after it was withdrawn, so the other statuses are queried, too.
    A long period may be split over several requests, each returning the outages that overlap its part, so duplicates are dropped.
    """
    frames = []
    for status, code in STATUSES.items():
        try:
            frame = client.query_unavailability_of_generation_units(
                country_code, start=start, end=end, docstatus=code
            )
        except NoMatchingDataError:
            continue
        frames.append(frame.reset_index().assign(docstatus=status))
    if not frames:
        return pd.DataFrame()
    outages = pd.concat(frames).drop_duplicates()
    outages = outages[
        outages["revision"] == outages.groupby("mrid")["revision"].transform("max")
    ]
    off = outages.loc[outages["docstatus"] != ACTIVE, "mrid"]
    return outages[~outages["mrid"].isin(off)].set_index("created_doc_time")


class EntsoeOutagesSensorsSchema(Schema):
    """The sensors to import into, one per series; each is optional, but at least one is needed."""

    total = SensorIdField()
    planned = SensorIdField()
    unplanned = SensorIdField()

    @validates_schema
    def validate_at_least_one_sensor(self, data, **kwargs):
        if not data:
            raise ValidationError(
                f"Name at least one sensor to import into, out of: {', '.join(OUTPUTS)}."
            )


class EntsoeOutagesConfigSchema(Schema):
    sensors = fields.Nested(EntsoeOutagesSensorsSchema, required=True)
    country_code = fields.String(
        data_key="country-code", load_default=None, allow_none=True
    )
    country_timezone = fields.String(
        data_key="country-timezone", load_default=None, allow_none=True
    )


class EntsoeOutagesParametersSchema(Schema):
    days_ahead = fields.Integer(
        data_key="days-ahead", load_default=30, validate=validate.Range(min=1, max=365)
    )


class EntsoeOutagesImporter(DataGenerator):
    """Fetch the capacity that generation outages make unavailable, in total and by kind, for the days ahead."""

    __data_generator_base__ = "market"
    __version__ = "0.1"
    _config_schema = EntsoeOutagesConfigSchema()
    _parameters_schema = EntsoeOutagesParametersSchema()

    @classmethod
    def get_data_source_info(cls) -> dict:
        """Name the automation's source after ENTSO-E, as the CLI import names its source."""
        source_info = super().get_data_source_info()
        source_info["source"] = current_app.config.get(
            "ENTSOE_DATA_SOURCE_NAME", DEFAULT_DATA_SOURCE_NAME
        )
        return source_info

    def get_provider_account(self):
        """Have the source belong to the ENTSO-E account, as the CLI import's does, when the asset is public.

        FlexMeasures asks for this from v1.3.0 on, and only when no organisation owns the asset.
        """
        return get_or_create_entsoe_account()

    @property
    def output_sensors(self) -> list:
        return self._resolve_sensors(*self._config["sensors"].values())

    def _compute(self, days_ahead: int = 30) -> list[dict]:
        country_code, timezone = ensure_country_code_and_timezone(
            self._config.get("country_code"), self._config.get("country_timezone")
        )
        # From tomorrow on, so that what is recorded for a day is what was known before that day.
        today = pd.Timestamp(datetime.now(pytz.timezone(timezone)).date(), tz=timezone)
        start = today + pd.DateOffset(days=1)
        end = start + pd.DateOffset(days=days_ahead)
        client = create_entsoe_client()
        log, now = start_import_log("outage", start, end, country_code, timezone)
        outages = query_active_outages(client, country_code, start, end)

        results = []
        for output, sensor in self._config["sensors"].items():
            kind = OUTPUTS[output]
            if kind is None or outages.empty:
                selected = outages
            else:
                selected = outages[outages["businesstype"] == kind]
            unavailable_mw = aggregate_outages_to_hourly_unavailable_mw(
                selected, start, end
            )
            log.debug("Unavailable capacity (%s): \n%s", output, unavailable_mw)
            beliefs = BeliefsDataFrame(
                resample_if_needed(unavailable_mw, sensor),
                source=self.data_source,
                sensor=sensor,
                # Outages change at any time, so unlike for day-ahead data, this is simply now.
                belief_time=now,
            )
            results.append({"sensor": sensor, "data": beliefs})
        return results
