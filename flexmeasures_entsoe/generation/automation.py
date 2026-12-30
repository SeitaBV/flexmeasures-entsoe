"""Automation support for importing ENTSO-E day-ahead generation forecasts."""

import pandas as pd
from flask import current_app
from marshmallow import fields, Schema, validate, validates_schema, ValidationError

from flexmeasures.data.models.data_sources import DataGenerator
from flexmeasures.data.schemas import SensorIdField

from .. import DEFAULT_DATA_SOURCE_NAME
from ..utils import (
    count_covered_periods,
    counted_resolution,
    covered_durations,
    create_entsoe_client,
    drop_data_at_or_after,
    ensure_country_code_and_timezone,
    entsoe_series_to_beliefs,
    get_job_creation_time,
    get_or_create_entsoe_account,
    parse_from_and_to_dates,
    resample_if_needed,
    spread_over_periods,
    start_import_log,
)

# Output names in the config, mapped to the columns of ENTSO-E's wind & solar forecast.
GREEN_OUTPUTS = {
    "solar": "Solar",
    "wind_onshore": "Wind Onshore",
    "wind_offshore": "Wind Offshore",
}
OUTPUTS = ("scheduled_generation", *GREEN_OUTPUTS, "co2_intensity")
# The column entsoe-py names the scheduled generation, when it also returns scheduled consumption.
SCHEDULED_GENERATION_COLUMN = "Scheduled Aggregated"


class EntsoeDayAheadGenerationSensorsSchema(Schema):
    """The sensors to import into, one per series; each is optional, but at least one is needed."""

    scheduled_generation = SensorIdField(data_key="scheduled-generation")
    solar = SensorIdField()
    wind_onshore = SensorIdField(data_key="wind-onshore")
    wind_offshore = SensorIdField(data_key="wind-offshore")
    co2_intensity = SensorIdField(data_key="co2-intensity")

    @validates_schema
    def validate_at_least_one_sensor(self, data, **kwargs):
        if not data:
            raise ValidationError(
                f"Name at least one sensor to import into, out of: {', '.join(self.fields[name].data_key or name for name in OUTPUTS)}."
            )


class EntsoeDayAheadGenerationConfigSchema(Schema):
    sensors = fields.Nested(EntsoeDayAheadGenerationSensorsSchema, required=True)
    country_code = fields.String(
        data_key="country-code", load_default=None, allow_none=True
    )
    country_timezone = fields.String(
        data_key="country-timezone", load_default=None, allow_none=True
    )


class EntsoeDayAheadGenerationParametersSchema(Schema):
    import_range = fields.String(
        data_key="import-range",
        load_default="today-and-tomorrow",
        validate=validate.OneOf(["today", "tomorrow", "today-and-tomorrow"]),
    )
    fail_on_incomplete_data = fields.Boolean(
        data_key="fail-on-incomplete-data", load_default=False
    )


class EntsoeDayAheadGenerationImporter(DataGenerator):
    """Fetch recurring day-ahead generation forecasts from ENTSO-E, and derive their CO₂ intensity.

    Like the CLI command `import-day-ahead-generation`, it imports scheduled generation,
    the solar, onshore wind and offshore wind forecasts, and the estimated CO₂ intensity,
    but only into the sensors named in the config, and it only queries ENTSO-E for what those need.
    """

    __data_generator_base__ = "market"
    __version__ = "0.10"
    _config_schema = EntsoeDayAheadGenerationConfigSchema()
    _parameters_schema = EntsoeDayAheadGenerationParametersSchema()

    @classmethod
    def get_data_source_info(cls) -> dict:
        """Name the automation's source after ENTSO-E, as the CLI import names its source.

        The automation records all its series under this one source,
        including the CO₂ intensity, which the CLI records under its derived-data source.
        """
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

    def _compute(
        self,
        import_range: str = "today-and-tomorrow",
        fail_on_incomplete_data: bool = False,
    ) -> list[dict]:
        sensors = self._config["sensors"]
        country_code, country_timezone = ensure_country_code_and_timezone(
            self._config.get("country_code"),
            self._config.get("country_timezone"),
        )
        from_time, until_time = parse_from_and_to_dates(
            None,
            None,
            country_timezone,
            default_to=import_range,
            now=get_job_creation_time(),
        )
        needs_scheduled = (
            "scheduled_generation" in sensors or "co2_intensity" in sensors
        )
        needs_green = "co2_intensity" in sensors or any(
            output in sensors for output in GREEN_OUTPUTS
        )
        client = create_entsoe_client()
        log, now = start_import_log(
            "day-ahead generation",
            from_time,
            until_time,
            country_code,
            country_timezone,
        )

        series: dict[str, pd.Series] = {}
        if needs_scheduled:
            log.info("Getting scheduled generation ...")
            # We assume that the green (solar & wind) generation is not included in this (it is not scheduled).
            scheduled_generation = client.query_generation_forecast(
                country_code, start=from_time, end=until_time
            )
            if isinstance(scheduled_generation, pd.DataFrame):
                # When a zone also publishes scheduled consumption, entsoe-py returns a frame with a column for each,
                # in the order of the document, so the generation column is picked by name.
                if SCHEDULED_GENERATION_COLUMN not in scheduled_generation.columns:
                    raise ValueError(
                        f"ENTSO-E returned no scheduled generation for {country_code}, only {', '.join(scheduled_generation.columns)}."
                    )
                scheduled_generation = scheduled_generation[SCHEDULED_GENERATION_COLUMN]
            series["scheduled_generation"] = self._check(
                scheduled_generation, "scheduled generation", until_time
            )
        if needs_green:
            log.info("Getting green generation ...")
            green_generation = client.query_wind_and_solar_forecast(
                country_code, start=from_time, end=until_time, psr_type=None
            )
            green_generation = self._check(
                green_generation, "wind & solar forecast", until_time
            )
            series.update(self._green_series(green_generation, sensors, country_code))
        if "co2_intensity" in sensors:
            log.info("Computing CO₂ content from the MWh values ...")
            series["co2_intensity"] = self._co2_intensity(series, until_time)

        results = []
        for output in OUTPUTS:
            if output not in sensors:
                continue
            sensor = sensors[output]
            output_series = series[output]
            if fail_on_incomplete_data:
                resolution = counted_resolution(sensor)
                expected_periods = int((until_time - from_time) / resolution)
                covered_periods = count_covered_periods(
                    output_series, until_time, resolution
                )
                if covered_periods < expected_periods:
                    raise ValueError(
                        f"ENTSO-E returned incomplete data for {sensor.name}: "
                        f"expected {expected_periods} periods but got {covered_periods}."
                    )
            output_series = resample_if_needed(output_series, sensor)
            log.debug("%s: \n%s", sensor.name, output_series)
            beliefs = entsoe_series_to_beliefs(
                output_series,
                sensor,
                self.data_source,
                country_timezone,
                now,
            )
            results.append({"sensor": sensor, "data": beliefs})
        return results

    @staticmethod
    def _green_series(
        green_generation: pd.DataFrame, sensors: dict, country_code: str
    ) -> dict[str, pd.Series]:
        """Pick the wind & solar columns that the configured sensors need, without their missing values.

        A column published at a coarser resolution than the others has no values in between.
        """
        series = {}
        for output, column in GREEN_OUTPUTS.items():
            if output not in sensors and "co2_intensity" not in sensors:
                continue
            values = (
                green_generation[column].dropna()
                if column in green_generation.columns
                else pd.Series(dtype=float)
            )
            if not values.empty:
                series[output] = values
            elif output in sensors:
                raise ValueError(
                    f"ENTSO-E returned no {column} forecast for {country_code}."
                )
        return series

    @staticmethod
    def _co2_intensity(
        series: dict[str, pd.Series], until_time: pd.Timestamp
    ) -> pd.Series:
        """Derive the CO₂ intensity from the scheduled generation and the wind & solar forecast."""
        # Imported here, as the CLI module registers its command on the plugin's blueprint, which imports this module.
        from .day_ahead import calculate_CO2_content_in_kg

        # The derivation needs all series at the same timestamps, so each is spread over the finest step among them.
        # Only timestamps that every published series covers get an intensity, so a gap in one stays a gap.
        published = {
            column: series[output]
            for output, column in GREEN_OUTPUTS.items()
            if output in series
        }
        step = min(
            min(covered_durations(s.index, until_time).values())
            for s in [series["scheduled_generation"], *published.values()]
        )
        scheduled = spread_over_periods(
            series["scheduled_generation"], until_time, step
        )
        green = pd.DataFrame(index=scheduled.index)
        for column, values in published.items():
            green[column] = spread_over_periods(values, until_time, step)
        green = green.dropna()
        scheduled = scheduled.loc[green.index]
        # A zone without some kind of green generation (e.g. no offshore wind in Austria) leaves its column out.
        for column in GREEN_OUTPUTS.values():
            if column not in green.columns:
                green[column] = 0.0
        co2_in_kg = calculate_CO2_content_in_kg(scheduled, green)
        all_generation = scheduled + green[list(GREEN_OUTPUTS.values())].sum(
            axis="columns"
        )
        return (co2_in_kg / all_generation).dropna()

    @staticmethod
    def _check(data, description: str, until_time: pd.Timestamp):
        """Leave out data at the exclusive end of the period, and refuse an empty result."""
        data = drop_data_at_or_after(data, until_time=until_time)
        if data.empty:
            raise ValueError(
                f"ENTSO-E returned no day-ahead {description} for the requested period."
            )
        return data
