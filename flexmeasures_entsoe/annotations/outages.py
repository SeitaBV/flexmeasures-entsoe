"""Automation support for annotating a transmission zone with the outages of its generation units, as ENTSO-E publishes them."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import pandas as pd
import pytz
from entsoe.exceptions import NoMatchingDataError
from entsoe.mappings import lookup_area
from flask import current_app
from flexmeasures import Asset
from flexmeasures.data import db
from flexmeasures.data.models.annotations import (
    Annotation,
    GenericAssetAnnotationRelationship,
)
from flexmeasures.data.models.data_sources import DataGenerator
from flexmeasures.data.schemas import SensorIdField
from marshmallow import Schema, ValidationError, fields, validate, validates_schema
from sqlalchemy import func, select
from timely_beliefs import BeliefsDataFrame

from .. import DEFAULT_DATA_SOURCE_NAME
from ..prices.regressors import (
    aggregate_outages_to_hourly_unavailable_mw,
    timezone_for,
)
from ..utils import (
    create_entsoe_client,
    resample_if_needed,
    start_import_log,
)
from .utils import annotate_asset, get_automation_asset

ACTIVE = "Active"
# The statuses to query, with the code ENTSO-E uses for each
STATUSES = {ACTIVE: "A05", "Cancelled": "A09", "Withdrawn": "A13"}
# An annotation ends with the ID of its outage in brackets, which is how the revisions of one outage are recognized.
KEY_PATTERN = r"\[([^][]+)\]$"


@dataclass(frozen=True)
class Outage:
    """One revision of the outage of one generation unit."""

    key: str
    status: str
    kind: str  # such as "Planned maintenance"
    unit: str
    start: pd.Timestamp
    end: pd.Timestamp
    unavailable_mw: float | None  # at most, during the outage
    published_at: pd.Timestamp

    @property
    def content(self) -> str:
        if self.status != ACTIVE:
            return f"{self.status} {self.kind[0].lower()}{self.kind[1:]}: {self.unit} [{self.key}]"
        capacity = (
            "unknown capacity"
            if self.unavailable_mw is None
            else f"up to {self.unavailable_mw:.0f} MW"
        )
        return f"{self.kind}: {self.unit}, {capacity} unavailable [{self.key}]"


def query_outages(
    client, country_code: str, start: pd.Timestamp, end: pd.Timestamp
) -> pd.DataFrame:
    """Get the outages that overlap the period, including cancelled and withdrawn ones.

    Each status is queried by itself, rather than relying on which ones ENTSO-E returns by default.
    A period may be split over several requests, each returning the outages that overlap its part, so duplicates are dropped.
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
    outages = pd.concat(frames, ignore_index=True)
    return outages.drop_duplicates(
        ["mrid", "revision", "docstatus", "production_resource_id", "start", "end"]
    )


def parse_outages(rows: pd.DataFrame) -> list[Outage]:
    """Summarize the rows, one per period of an outage, as one outage each, in the order they were published."""
    if rows.empty:
        return []
    rows = rows.assign(
        # Without available capacity given, the unit is fully unavailable.
        unavailable=rows["nominal_power"].astype(float)
        - pd.to_numeric(rows["avail_qty"]).fillna(0)
    )
    units_per_document = rows.groupby("mrid")["production_resource_id"].nunique()
    outages = []
    for (mrid, _, _, resource_id), group in rows.groupby(
        ["mrid", "revision", "docstatus", "production_resource_id"], sort=False
    ):
        first = group.iloc[0]
        # Leave out the periods in which the unit is fully available, unless there are no others.
        affected = group[~(group["unavailable"] <= 0)]
        if affected.empty:
            affected = group
        unavailable = affected["unavailable"].max()
        # A generation unit's own name, or else that of its plant
        name = (
            first["production_resource_psr_name"]
            or first["production_resource_name"]
            or resource_id
        )
        outages.append(
            Outage(
                key=mrid if units_per_document[mrid] == 1 else f"{mrid}/{resource_id}",
                status=first["docstatus"],
                kind=first["businesstype"],
                unit=f"{name} ({first['plant_type']})" if first["plant_type"] else name,
                start=affected["start"].min(),
                end=affected["end"].max(),
                unavailable_mw=None if pd.isna(unavailable) else unavailable,
                published_at=first["created_doc_time"],
            )
        )
    return sorted(outages, key=lambda outage: outage.published_at)


def get_latest_annotations(asset: Asset, keys: set[str]) -> dict[str, Annotation]:
    """Return what was last recorded on the asset about each of the given outages, if anything."""
    key = func.substring(Annotation.content, KEY_PATTERN)
    rows = db.session.execute(
        select(key, Annotation)
        .join(
            GenericAssetAnnotationRelationship,
            GenericAssetAnnotationRelationship.annotation_id == Annotation.id,
        )
        .filter(
            GenericAssetAnnotationRelationship.generic_asset_id == asset.id,
            Annotation.type == "label",
            Annotation.belief_time.is_not(None),
            key.in_(keys),
        )
        .order_by(Annotation.belief_time, Annotation.id)
    )
    return {key: annotation for key, annotation in rows}


def to_annotation(
    outage: Outage, latest: Annotation | None, min_unavailable_mw: float, source
) -> Annotation | None:
    """Return the annotation to add for this revision of an outage, or None if there is nothing new to record.

    What was recorded before stays as it is.
    A revision is recorded as a new annotation, whose belief time is when the revision was published,
    so it remains clear what was known at any time.
    """
    start, end = outage.start, outage.end
    if latest is None:
        if outage.status != ACTIVE:
            return None
        if (
            outage.unavailable_mw is not None
            and outage.unavailable_mw < min_unavailable_mw
        ):
            return None
    else:
        if outage.published_at <= latest.belief_time:
            return None
        if outage.status != ACTIVE:
            # What is off is the outage as it was last recorded.
            start, end = latest.start, latest.end
        if (outage.content, start, end) == (latest.content, latest.start, latest.end):
            return None
    return Annotation(
        content=outage.content,
        start=start,
        end=end,
        belief_time=outage.published_at,
        source=source,
        type="label",
    )


def keep_latest_active_revisions(rows: pd.DataFrame) -> pd.DataFrame:
    """Leave out the outages that are off, and the revisions that were superseded."""
    if rows.empty:
        return rows
    latest = rows.groupby("mrid")["revision"].transform("max")
    off = rows.loc[(rows["revision"] == latest) & (rows["docstatus"] != ACTIVE), "mrid"]
    return rows[(rows["revision"] == latest) & ~rows["mrid"].isin(off)]


class OutagesConfigSchema(Schema):
    country_code = fields.String(data_key="country-code", required=True)
    country_timezone = fields.String(
        data_key="country-timezone", load_default=None, allow_none=True
    )
    # Optionally also record the total unavailable capacity here
    sensor = SensorIdField(load_default=None, allow_none=True)

    @validates_schema
    def validate_country_and_timezone(self, data, **kwargs):
        try:
            lookup_area(data["country_code"])
        except (KeyError, ValueError) as exc:
            raise ValidationError(
                f"ENTSO-E has no country or zone '{data['country_code']}'.",
                "country-code",
            ) from exc
        timezone = data.get("country_timezone")
        if timezone is not None and timezone not in pytz.all_timezones_set:
            raise ValidationError(f"Unknown timezone '{timezone}'.", "country-timezone")


class OutagesParametersSchema(Schema):
    days_ahead = fields.Integer(
        data_key="days-ahead", load_default=30, validate=validate.Range(min=2, max=365)
    )
    # Also look back, to find out about outages that ended earlier than announced.
    days_back = fields.Integer(
        data_key="days-back", load_default=7, validate=validate.Range(min=0, max=365)
    )
    min_unavailable_mw = fields.Float(
        data_key="min-unavailable-mw", load_default=100, validate=validate.Range(min=0)
    )


class EntsoeOutageAnnotator(DataGenerator):
    """Annotate the automation's asset with outages of generation units, and optionally record the total unavailable capacity."""

    __data_generator_base__ = "annotator"
    __version__ = "0.1"
    _config_schema = OutagesConfigSchema()
    _parameters_schema = OutagesParametersSchema()

    @classmethod
    def get_data_source_info(cls) -> dict:
        """Name the source after ENTSO-E, like those of the imports."""
        source_info = super().get_data_source_info()
        source_info["source"] = current_app.config.get(
            "ENTSOE_DATA_SOURCE_NAME", DEFAULT_DATA_SOURCE_NAME
        )
        return source_info

    @property
    def output_sensors(self) -> list:
        return self._resolve_sensors(self._config.get("sensor"))

    def _compute(
        self,
        days_ahead: int = 30,
        days_back: int = 7,
        min_unavailable_mw: float = 100,
    ) -> list[dict]:
        asset = get_automation_asset()
        country_code = self._config["country_code"]
        timezone = str(
            self._config.get("country_timezone") or timezone_for(country_code)
        )
        today = pd.Timestamp(datetime.now(pytz.timezone(timezone)).date(), tz=timezone)
        start = today - pd.DateOffset(days=days_back)
        end = today + pd.DateOffset(days=days_ahead)
        client = create_entsoe_client()
        log, now = start_import_log("outage", start, end, country_code, timezone)
        rows = query_outages(client, country_code, start, end)

        outages = parse_outages(rows)
        latest = get_latest_annotations(asset, {outage.key for outage in outages})
        added = 0
        for outage in outages:
            annotation = to_annotation(
                outage, latest.get(outage.key), min_unavailable_mw, self.data_source
            )
            if annotation is None:
                continue
            annotate_asset(asset, annotation)
            latest[outage.key] = annotation
            added += 1
        log.info(
            f"Added {added} annotations about {len(outages)} outages to asset {asset.id}."
        )

        sensor = self._config.get("sensor")
        if sensor is None:
            return []
        # Only from tomorrow on, so that what is recorded for a day is what was known before that day.
        # The capacity may change at any time, so unlike for day-ahead data, the belief time is simply now.
        unavailable_mw = aggregate_outages_to_hourly_unavailable_mw(
            keep_latest_active_revisions(rows), today + pd.DateOffset(days=1), end
        )
        beliefs = BeliefsDataFrame(
            resample_if_needed(unavailable_mw, sensor),
            source=self.data_source,
            sensor=sensor,
            belief_time=now,
        )
        return [{"sensor": sensor, "data": beliefs}]
