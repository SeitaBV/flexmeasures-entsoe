import contextlib
from typing import Dict, Optional, Tuple, Union
from datetime import datetime, time, timedelta
from logging import Filter, Logger, LogRecord, getLogger

from entsoe import EntsoePandasClient
from flask import current_app, has_app_context
from packaging import version
from pandas.tseries.frequencies import to_offset
from pandas.tseries.offsets import BaseOffset
import numpy as np
from requests.adapters import HTTPAdapter
from sqlalchemy import distinct, func
from urllib3.util.retry import Retry
import pandas as pd
import click
import pytz
import requests
import entsoe

from flexmeasures.data.utils import get_data_source, save_to_db
from flexmeasures import (
    Asset,
    AssetType,
    Sensor,
    Source,
    __version__ as flexmeasures_version,
)
from flexmeasures.data import db
from flexmeasures.data.models.time_series import TimedBelief
from flexmeasures.utils.time_utils import server_now
from timely_beliefs import BeliefsDataFrame
from flexmeasures.cli.utils import MsgStyle
from . import (
    DEFAULT_DATA_SOURCE_NAME,
    DEFAULT_DERIVED_DATA_SOURCE,
    DEFAULT_COUNTRY_CODE,
    DEFAULT_COUNTRY_TIMEZONE,
    DEFAULT_MAX_RETRIES,
    DEFAULT_BACKOFF_FACTOR,
    DEFAULT_TIMEOUT,
)  # noqa: E402

# Temporary problems on ENTSO-E's side (not e.g. the 400 it answers "no matching data" with)
RETRY_STATUS_CODES = (429, 500, 502, 503, 504)

# ENTSO-E's rate limit can block a client for about 10 minutes; we wait at most this long (in seconds).
MAX_RETRY_AFTER = 120


FM_SUPPORTS_ACCOUNT_LINKED_SOURCES = version.parse(
    flexmeasures_version
) >= version.parse("0.32")

if FM_SUPPORTS_ACCOUNT_LINKED_SOURCES:
    from flexmeasures import Account
    from flexmeasures.data.services.data_sources import get_or_create_source


def _find_existing_source(source_name: str, source_type: str) -> Optional[Source]:
    """Find the oldest source the CLI import records under.

    Sources with a model belong to a data generator, such as the day-ahead price automation's,
    which shares the ENTSO-E name but has a configuration, and records under the organisation owning its asset if there is one,
    so the CLI leaves them out.
    """
    return (
        Source.query.filter(
            Source.name == source_name,
            Source.type == source_type,
            # FlexMeasures counts an empty model as none, so match both.
            func.coalesce(Source.model, "") == "",
        )
        .order_by(Source.id)
        .first()
    )


def get_or_create_entsoe_account():
    """Make sure we have an account for the ENTSO-E provider service."""
    account_name = current_app.config.get(
        "ENTSOE_DATA_SOURCE_NAME", DEFAULT_DATA_SOURCE_NAME
    )
    entsoe_account = Account.query.filter(
        Account.name == account_name,
    ).one_or_none()
    if entsoe_account is None:
        entsoe_account = Account(name=account_name)
        db.session.add(entsoe_account)
        db.session.flush()
    return entsoe_account


def _ensure_entsoe_source(
    source_name: str,
    source_type: str,
    legacy_source_type: Optional[str] = None,
) -> Source:
    """Reuse legacy sources when possible while branching explicitly on FM version."""
    entsoe_account = None
    if FM_SUPPORTS_ACCOUNT_LINKED_SOURCES:
        entsoe_account = get_or_create_entsoe_account()

    existing_source = _find_existing_source(source_name, source_type)
    if existing_source is None and legacy_source_type is not None:
        existing_source = _find_existing_source(source_name, legacy_source_type)
        if existing_source is not None:
            existing_source.type = source_type

    if existing_source is not None:
        if (
            entsoe_account is not None
            and getattr(existing_source, "account", None) is None
        ):
            existing_source.account = entsoe_account
        return existing_source

    if not FM_SUPPORTS_ACCOUNT_LINKED_SOURCES:
        return get_data_source(
            data_source_name=source_name,
            data_source_type=source_type,
        )

    source_kwargs = dict(
        source=source_name,
        source_type=source_type,
        # Without this, the source of an automation could be found, as it can have the same name, type and account.
        model="",
        flush=False,
    )
    if entsoe_account is not None:
        source_kwargs["account"] = entsoe_account
    return get_or_create_source(**source_kwargs)


def ensure_data_source() -> Source:
    """Make sure we have a raw ENTSO-E data source of type "market"."""
    return _ensure_entsoe_source(
        source_name=current_app.config.get(
            "ENTSOE_DATA_SOURCE_NAME", DEFAULT_DATA_SOURCE_NAME
        ),
        source_type="market",
        legacy_source_type="forecasting script",
    )


def ensure_data_source_for_derived_data() -> Source:
    """Make sure we have a data source for data derived from ENTSO-E data."""
    return _ensure_entsoe_source(
        source_name=current_app.config.get(
            "ENTSOE_DERIVED_DATA_SOURCE", DEFAULT_DERIVED_DATA_SOURCE
        ),
        source_type="forecasting script",
    )


def ensure_transmission_zone_asset(country_code: str) -> Asset:
    """
    Ensure a GenericAsset exists to model the transmission zone for which this plugin gathers data.
    """
    transmission_zone_type = AssetType.query.filter(
        AssetType.name == "transmission zone"
    ).one_or_none()
    if not transmission_zone_type:
        current_app.logger.info("Adding transmission zone type ...")
        transmission_zone_type = AssetType(
            name="transmission zone",
            description="A grid regulated & balanced as a whole, usually a national grid.",
        )
        db.session.add(transmission_zone_type)
    ga_name = f"{country_code} transmission zone"
    transmission_zone = Asset.query.filter(Asset.name == ga_name).one_or_none()
    if not transmission_zone:
        current_app.logger.info(f"Adding {ga_name} ...")
        transmission_zone = Asset(
            name=ga_name,
            generic_asset_type=transmission_zone_type,
            account_id=None,  # public
        )
        db.session.add(transmission_zone)
    db.session.commit()
    return transmission_zone


def ensure_sensors(
    sensor_specifications: Tuple,
    country_code: str,
    timezone: str,
) -> Dict[str, Sensor]:
    """
    Ensure a GenericAsset exists to model the transmission zone for which this plugin gathers
    generation data, then add specified sensors for relevant data we collect.

    If new sensors got created, the session has been flushed.
    """
    sensors = {}
    sensors_created: bool = False
    transmission_zone = ensure_transmission_zone_asset(country_code)
    for sensor_name, unit, event_resolution, data_by_entsoe in sensor_specifications:
        sensor = Sensor.query.filter(
            Sensor.name == sensor_name,
            Sensor.unit == unit,
            Sensor.generic_asset == transmission_zone,
        ).one_or_none()
        if not sensor:
            current_app.logger.info(f"Adding sensor {sensor_name} ...")
            sensor = Sensor(
                name=sensor_name,
                unit=unit,
                generic_asset=transmission_zone,
                timezone=timezone,
                event_resolution=event_resolution,
            )
            db.session.add(sensor)
            sensors_created = True
        elif sensor.event_resolution != event_resolution:
            current_app.logger.warning(
                f"The {sensor_name} sensor exists, but has a resolution of {sensor.event_resolution} instead of {event_resolution}. Please refer the 'October 1st 2025 go-live' instructions in `README.md`."
            )
        sensor.data_by_entsoe = data_by_entsoe
        sensors[sensor_name] = sensor
    if sensors_created:
        db.session.flush()
    return sensors


def get_auth_token_from_config_and_set_server_url() -> str:
    """
    Read ENTSOE auth token from config, raise if not given.
    If test server is supposed to be used, we'll try to read the token
    usable for that, and also change the URL.
    """
    use_test_server = current_app.config.get("ENTSOE_USE_TEST_SERVER", False)
    if use_test_server:
        auth_token = current_app.config.get("ENTSOE_AUTH_TOKEN_TEST_SERVER")
        entsoe.entsoe.URL = "https://iop-transparency.entsoe.eu/api"
    else:
        auth_token = current_app.config.get("ENTSOE_AUTH_TOKEN")
        entsoe.entsoe.URL = "https://web-api.tp.entsoe.eu/api"
    if not auth_token:
        click.echo("Setting ENTSOE_AUTH_TOKEN seems empty!")
        raise click.Abort
    return auth_token


def ensure_country_code_and_timezone(
    country_code: Optional[str] = None,
    country_timezone: Optional[str] = None,
) -> Tuple[str, str]:
    if country_code is None:
        country_code = current_app.config.get(
            "ENTSOE_COUNTRY_CODE", DEFAULT_COUNTRY_CODE
        )
    if country_timezone is None:
        country_timezone = current_app.config.get(
            "ENTSOE_COUNTRY_TIMEZONE", DEFAULT_COUNTRY_TIMEZONE
        )
    return country_code, country_timezone


REDACTED = "***"

LOGGERS_SHOWING_URLS = ("urllib3.connectionpool", "urllib3.util.retry", "entsoe.entsoe")


def redact_token(text: str, token: str) -> str:
    """Replace the ENTSO-E token in a text, wherever it appears (in a URL, in logged request parameters, ...).

    The token itself is matched, rather than the forms it is sent in, so no form is missed.
    """
    if not token:
        return text
    return text.replace(token, REDACTED)


class RedactTokenFilter(Filter):
    """Replaces the tokens it knows of in log messages. Each TokenRedactingEntsoePandasClient adds its own."""

    def __init__(self) -> None:
        super().__init__()
        self.tokens: set[str] = set()

    def filter(self, record: LogRecord) -> bool:
        message = record.getMessage()
        for token in self.tokens:
            message = redact_token(message, token)
        record.msg, record.args = message, None
        return True


TOKEN_REDACTING_LOG_FILTER = RedactTokenFilter()


def install_token_redacting_log_filters():
    """Keep the token out of the log messages of urllib3 (e.g. its retry warnings) and entsoe-py, which show the request URL or parameters."""
    for logger_name in LOGGERS_SHOWING_URLS:
        getLogger(logger_name).addFilter(TOKEN_REDACTING_LOG_FILTER)


class TokenRedactingEntsoePandasClient(EntsoePandasClient):
    """An ENTSO-E client whose request errors do not hold the API token.

    entsoe-py sends the token as the securityToken query parameter,
    and requests puts the full URL into its error messages, for an HTTP error status as well as for a connection error or timeout.
    Those messages end up in logs, in the error an automation run records (shown to whoever may read the automation, and in monitoring digests),
    and in the job's stored traceback.
    So a failed request is raised again as the same kind of error, with the token replaced, and without the original error (or its response) attached.
    The token is also replaced in the log messages of urllib3 and entsoe-py (see install_token_redacting_log_filters).
    """

    def __init__(self, api_key: str, **kwargs):
        super().__init__(api_key=api_key, **kwargs)
        TOKEN_REDACTING_LOG_FILTER.tokens.add(api_key)

    def _base_request(
        self, params: dict, start: pd.Timestamp, end: pd.Timestamp
    ) -> requests.Response:
        try:
            return super()._base_request(params=params, start=start, end=end)
        except requests.RequestException as exc:
            redacted = type(exc)(redact_token(str(exc), self.api_key))
        raise redacted from None


class CappedRetry(Retry):
    """Retry that waits at most MAX_RETRY_AFTER seconds, even if a Retry-After header asks for longer."""

    def get_retry_after(self, response) -> float | None:
        retry_after = super().get_retry_after(response)
        if retry_after is None:
            return None
        return min(retry_after, MAX_RETRY_AFTER)


def create_http_session(max_retries: int, backoff_factor: float) -> requests.Session:
    """
    Create a session that retries connection errors, timeouts and RETRY_STATUS_CODES,
    with exponential backoff (or as long as a Retry-After header asks, up to MAX_RETRY_AFTER).
    Once retries run out, the last error response is returned rather than raised,
    so entsoe-py can still parse ENTSO-E's error message from it.
    """
    retry = CappedRetry(
        total=max_retries,
        backoff_factor=backoff_factor,
        status_forcelist=RETRY_STATUS_CODES,
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def create_entsoe_client() -> EntsoePandasClient:
    auth_token = get_auth_token_from_config_and_set_server_url()
    config = current_app.config
    session = create_http_session(
        max_retries=int(config.get("ENTSOE_MAX_RETRIES", DEFAULT_MAX_RETRIES)),
        backoff_factor=float(
            config.get("ENTSOE_BACKOFF_FACTOR", DEFAULT_BACKOFF_FACTOR)
        ),
    )
    client = TokenRedactingEntsoePandasClient(
        api_key=auth_token,
        session=session,
        # Our session already retries (with backoff), so switch off entsoe-py's own
        # fixed-delay retry, which would otherwise multiply the number of attempts.
        retry_count=1,
        retry_delay=0,
        timeout=int(config.get("ENTSOE_TIMEOUT", DEFAULT_TIMEOUT)),
    )
    return client


def expected_event_count(
    event_resolution: timedelta, from_time: pd.Timestamp, until_time: pd.Timestamp
) -> int:
    """Number of events of the given resolution between from_time and until_time (so 92 quarter-hours on a 23-hour day)."""
    return int((until_time - from_time) / event_resolution)


def has_complete_data(
    sensor: Sensor,
    source: Source,
    from_time: pd.Timestamp,
    until_time: pd.Timestamp,
) -> bool:
    """
    Check whether the source has already saved data for every event between from_time and until_time.

    Only the given source counts, as e.g. price forecasts are often saved on the same sensor.
    """
    saved_periods = (
        db.session.query(func.count(distinct(TimedBelief.event_start)))
        .filter(
            TimedBelief.sensor_id == sensor.id,
            TimedBelief.source_id == source.id,
            TimedBelief.event_start >= from_time,
            TimedBelief.event_start < until_time,
        )
        .scalar()
    )
    return saved_periods >= expected_event_count(
        sensor.event_resolution, from_time, until_time
    )


def abort_if_data_empty(data: Union[pd.DataFrame, pd.Series]):
    if data.empty:
        click.echo(
            "Result is empty. Probably ENTSO-E does not provide these forecasts yet ..."
        )
        raise click.Abort


# Resolutions in which ENTSO-E publishes the series imported here, longest first.
ENTSOE_RESOLUTIONS = (pd.Timedelta(hours=1), pd.Timedelta(minutes=15))


def count_covered_periods(
    data: Union[pd.DataFrame, pd.Series],
    until_time: pd.Timestamp,
    resolution: timedelta,
) -> int:
    """
    Count the periods of the given resolution that the data covers, before any resampling.

    Each row covers the longest ENTSO-E resolution that fits into the spacing to its nearest
    neighbour (the end of the queried period counts as the neighbour of the last row).
    So 24 hourly prices cover 96 quarter-hours, while a missing hour or quarter-hour stays
    uncovered, also in a series that mixes both resolutions.
    Without a DatetimeIndex, each row counts as one period.
    """
    if not isinstance(data.index, pd.DatetimeIndex):
        return len(data)
    covered = sum(covered_durations(data.index, until_time).values(), pd.Timedelta(0))
    return int(covered / resolution)


def covered_durations(
    index: pd.DatetimeIndex, until_time: pd.Timestamp
) -> dict[pd.Timestamp, pd.Timedelta]:
    """
    Map each start in the index to the duration its row covers, by the rule count_covered_periods describes.
    """
    starts = list(index.unique().sort_values())
    durations = {}
    for i, start in enumerate(starts):
        next_start = starts[i + 1] if i + 1 < len(starts) else until_time
        spacing = next_start - start
        if i > 0:
            spacing = min(spacing, start - starts[i - 1])
        durations[start] = next(
            (r for r in ENTSOE_RESOLUTIONS if r <= spacing),
            max(spacing, pd.Timedelta(0)),
        )
    return durations


def spread_over_periods(
    s: pd.Series, until_time: pd.Timestamp, step: pd.Timedelta
) -> pd.Series:
    """
    Repeat each value over the periods of the given step that its row covers.

    So an hourly value fills its four quarter-hours, while a missing hour stays missing,
    unlike a forward fill onto a finer index.
    """
    s = s[~s.index.duplicated(keep="last")].sort_index()
    durations = covered_durations(s.index, until_time)
    starts, values = [], []
    for start, value in s.items():
        for k in range(max(1, int(durations[start] / step))):
            starts.append(start + k * step)
            values.append(value)
    return pd.Series(values, index=pd.DatetimeIndex(starts), name=s.name)


def abort_if_data_incomplete(
    data: Union[pd.DataFrame, pd.Series],
    from_time: pd.Timestamp,
    until_time: pd.Timestamp,
    resolution: pd.Timedelta,
):
    expected_periods = int((until_time - from_time) / resolution)
    covered_periods = count_covered_periods(data, until_time, resolution)
    if covered_periods < expected_periods:
        click.secho(
            f"Result is incomplete. Expected {expected_periods} periods but got {covered_periods}. Probably ENTSO-E does not provide these forecasts yet ...",
            **MsgStyle.ERROR,
        )
        raise click.Abort


def drop_data_at_or_after(
    data: Union[pd.DataFrame, pd.Series], until_time: pd.Timestamp
) -> Union[pd.DataFrame, pd.Series]:
    """
    Drop the data from until_time onwards, which is the exclusive end of the queried period.
    entsoe-py includes data at the end of the period, as it cuts its result with truncate(before=start, after=end).
    """
    return data[data.index < until_time]


def parse_from_and_to_dates(
    from_date: Optional[datetime],
    until_date: Optional[datetime],
    country_timezone: str,
    default_to: str = "today-and-tomorrow",  # Can be "tomorrow" or "today"
) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """
    Parse CLI options for start and end date (or set default to today and tomorrow) for inout to entsoe-py
    Note: we expect only dates as input here, and until_date is inclusive, so we end at the midnight after it - so if from_date is equal to until_date, we return 00:00 and 24:00 of that day.
    The end is exclusive. Both are local midnights, so a day with a DST transition lasts 23 or 25 hours.
    Note:  entsoe-py expects time params as pd.Timestamp
    """
    tz = pytz.timezone(country_timezone)
    # Count in local calendar days (naive), and only localize the results
    today_start = datetime.combine(datetime.now(tz).date(), time())

    if default_to == "today":
        default_start = today_start
        default_end = today_start + timedelta(days=1)
    elif default_to == "tomorrow":
        default_start = today_start + timedelta(days=1)
        default_end = default_start + timedelta(days=1)
    elif default_to == "today-and-tomorrow":
        default_start = today_start
        default_end = default_start + timedelta(days=2)
    else:
        raise ValueError(
            f"Invalid default_to value: {default_to}. Expected 'today', 'tomorrow' or 'today-and-tomorrow'."
        )

    if from_date is None:
        start_date = pd.Timestamp(default_start, tzinfo=tz)
    else:
        start_date = pd.Timestamp(from_date, tzinfo=pytz.timezone(country_timezone))

    if until_date is None:
        end_date = pd.Timestamp(default_end, tzinfo=tz)
    else:
        # The until_date provided is considered inclusive, so we end at the midnight after it
        end_date = pd.Timestamp(until_date + timedelta(days=1), tzinfo=tz)

    return start_date, end_date


def _resample_mixed_resolutions(
    s: pd.Series, spacings: pd.Series, sensor: Sensor
) -> Optional[pd.Series]:
    """Resample a series that mixes resolutions (e.g. hourly followed by 15-minute prices).

    Each observation gets its own duration: the largest native resolution that fits within
    its closest neighbour spacing, so that observations next to a gap do not cover the gap.
    A spacing is a native resolution only if it holds for an unbroken run of at least 12 hours.
    ENTSO-E switches resolution between whole delivery days, so shorter regular stretches are
    treated as gaps, which keeps the previous behaviour for gappy data. (A gap pattern that
    repeats for 12 hours or more is indistinguishable from a coarser resolution.)
    Returns None if the series does not mix resolutions, including when one of its
    resolutions holds for less than 12 hours; such data keeps the previous behaviour.
    """
    run_id = spacings.ne(spacings.shift()).cumsum()
    run_span = spacings.groupby(run_id).transform("sum")
    native = pd.TimedeltaIndex(
        sorted(spacings[run_span >= pd.Timedelta(hours=12)].unique())
    )
    if len(native) <= 1:
        return None
    index_spacing = s.index.to_series().diff()
    nearest = pd.concat([index_spacing, index_spacing.shift(-1)], axis=1).min(axis=1)
    positions = native.searchsorted(nearest.values, side="right") - 1
    durations = native[positions.clip(min=0)]
    step = min(native[0], sensor.event_resolution)
    slots = np.asarray(durations // step)
    offsets = np.arange(slots.sum()) - np.repeat(slots.cumsum() - slots, slots)
    index = s.index.repeat(slots) + step * offsets
    s = pd.Series(s.values.repeat(slots), index=index, name=s.name)
    logger = current_app.logger if has_app_context() else getLogger(__name__)
    logger.warning(
        f"Data for {sensor.name} mixes resolutions {[str(r) for r in native]}, "
        f"resampling each part to the sensor resolution of {sensor.event_resolution}."
    )
    if step < sensor.event_resolution:
        s = s.resample(sensor.event_resolution).mean().dropna()
    return s


INFER_FREQ_RETURNS_OFFSET = "future.infer_freq_returns_offset"


def infer_frequency(index: pd.DatetimeIndex) -> Optional[BaseOffset]:
    """Infer the frequency of the index as an offset, or None if it has none.

    pandas 3.1 warns that pd.infer_freq will return an offset instead of a string,
    so we opt into that where pandas offers the option, and turn a string into an offset otherwise.
    """
    try:
        pd.get_option(INFER_FREQ_RETURNS_OFFSET)
    except KeyError:  # pandas < 3.1 has no such option
        options = contextlib.nullcontext()
    else:
        options = pd.option_context(INFER_FREQ_RETURNS_OFFSET, True)
    try:
        with options:
            frequency = pd.infer_freq(index)
    except ValueError:  # pd.infer_freq needs at least 3 timestamps
        return None
    return None if frequency is None else to_offset(frequency)


def resample_if_needed(s: pd.Series, sensor: Sensor) -> pd.Series:
    inferred_frequency = infer_frequency(s.index)
    if inferred_frequency is not None:
        inferred_resolution = pd.to_timedelta(inferred_frequency)
    else:
        # Gaps in the data (e.g. hours missing from a neighbour zone's series)
        # defeat pd.infer_freq. The most common spacing between consecutive
        # timestamps still identifies the resolution in that case.
        spacings = s.index.to_series().diff().dropna()
        if spacings.empty:
            raise ValueError(
                "Data has no discernible frequency from which to derive an event resolution."
            )
        mixed = _resample_mixed_resolutions(s, spacings, sensor)
        if mixed is not None:
            return mixed
        inferred_resolution = spacings.mode().iloc[0]
        logger = current_app.logger if has_app_context() else getLogger(__name__)
        logger.warning(
            f"Data for {sensor.name} has an irregular index (e.g. gaps), "
            f"assuming an event resolution of {inferred_resolution} "
            "(the most common timestamp spacing)."
        )
    target_resolution = sensor.event_resolution
    if inferred_resolution == target_resolution:
        return s
    elif inferred_resolution > target_resolution:
        current_app.logger.debug(f"Upsampling data for {sensor.name} ...")
        index = pd.date_range(
            s.index[0],
            s.index[-1] + inferred_resolution,
            freq=target_resolution,
            inclusive="left",
        )
        s = s.reindex(index).ffill()
    elif inferred_resolution < target_resolution:
        current_app.logger.debug(f"Downsampling data for {sensor.name} ...")
        # Gaps in the data leave empty (NaN) buckets, which are not saved as beliefs.
        s = s.resample(target_resolution).mean().dropna()
    current_app.logger.debug(f"Resampled data for {sensor.name}: \n%s" % s)
    return s


def save_entsoe_series(
    series: pd.Series,
    sensor: Sensor,
    entsoe_source: Source,
    country_timezone: str,
    now: Optional[datetime] = None,
):
    """
    Save a series gotten from ENTSO-E to a FlexMeasures database.
    """
    bdf = entsoe_series_to_beliefs(series, sensor, entsoe_source, country_timezone, now)

    # TODO: evaluate some traits of the data via FlexMeasures, see https://github.com/SeitaBV/flexmeasures-entsoe/issues/3
    status = save_to_db(bdf)
    if status == "success_but_nothing_new":
        current_app.logger.info("Done. These beliefs had already been saved before.")
    elif status == "success_with_unchanged_beliefs_skipped":
        current_app.logger.info("Done. Some beliefs had already been saved before.")


def entsoe_series_to_beliefs(
    series: pd.Series,
    sensor: Sensor,
    entsoe_source: Source,
    country_timezone: str,
    now: Optional[datetime] = None,
) -> BeliefsDataFrame:
    """Convert an ENTSO-E series into beliefs without saving it."""
    if not now:
        now = server_now().astimezone(pytz.timezone(country_timezone))
    belief_times = (
        (series.index.floor("D") - pd.Timedelta("6h"))
        .to_frame(name="clipped_belief_times")
        .clip(upper=now)
        .set_index("clipped_belief_times")
        .index
    )  # published no later than D-1 18:00 Brussels time
    return BeliefsDataFrame(
        series,
        source=entsoe_source,
        sensor=sensor,
        belief_time=belief_times,
    )


def start_import_log(
    import_type: str,
    from_time: pd.Timestamp,
    until_time: pd.Timestamp,
    country_code: str,
    country_timezone: str,
) -> Tuple[Logger, datetime]:
    log = current_app.logger
    log.info(
        f"Importing {import_type} data for {country_code} (timezone {country_timezone}), starting at {from_time}, up until {until_time}, from ENTSO-E at {entsoe.entsoe.URL} ..."
    )
    now = server_now().astimezone(pytz.timezone(country_timezone))
    return log, now
