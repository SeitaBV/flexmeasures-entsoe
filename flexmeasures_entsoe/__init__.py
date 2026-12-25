import os
import sys

from flask import Blueprint

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DEFAULT_COUNTRY_CODE = "NL"
DEFAULT_COUNTRY_TIMEZONE = "Europe/Amsterdam"  # This is what we receive, even if ENTSO-E documents Europe/Brussels
DEFAULT_DATA_SOURCE_NAME = "ENTSO-E"
DEFAULT_DERIVED_DATA_SOURCE = "FlexMeasures ENTSO-E"
DEFAULT_MAX_RETRIES = 5
DEFAULT_BACKOFF_FACTOR = 2  # seconds
DEFAULT_TIMEOUT = 60  # seconds

try:
    from ._version import __version__
except ImportError:  # source checkout loaded by path, never installed
    __version__ = "unknown"
__settings__ = {
    "ENTSOE_AUTH_TOKEN": dict(
        description="You can generate this token after you made an account at ENTSO-E.",
        level="error",
    ),
    "ENTSOE_COUNTRY_CODE": dict(
        level="warning",
        message_if_missing=f"'{DEFAULT_COUNTRY_CODE}' will be used as a default.",
    ),
    "ENTSOE_COUNTRY_TIMEZONE": dict(
        description="IANA timezone name used to localize ENTSO-E sensors.",
        level="info",
        message_if_missing=f"'{DEFAULT_COUNTRY_TIMEZONE}' will be used as a default.",
    ),
    "ENTSOE_USE_TEST_SERVER": dict(
        description="Boolean to indicate whether to use the ENTSO-E's iop test server instead of their production server",
        level="debug",
    ),
    "ENTSOE_AUTH_TOKEN_TEST_SERVER": dict(
        description="You can generate this token after you made an account at ENTSO-E.",
        level="debug",
    ),
    "ENTSOE_DERIVED_DATA_SOURCE": dict(
        description="String used to name the source of data that this plugin derives from ENTSO-E data, like a CO₂ signal.",
        level="info",
        message_if_missing=f"'{DEFAULT_DERIVED_DATA_SOURCE}' will be used as a default.",
    ),
    "ENTSOE_DATA_SOURCE_NAME": dict(
        description="String used to name the ENTSO-E data source and the account associated with it.",
        level="info",
        message_if_missing=f"'{DEFAULT_DATA_SOURCE_NAME}' will be used as a default.",
    ),
    "ENTSOE_MAX_RETRIES": dict(
        description="Number of times to retry a failing request to ENTSO-E (connection errors, timeouts, HTTP 429 and 5xx).",
        level="debug",
        message_if_missing=f"{DEFAULT_MAX_RETRIES} will be used as a default.",
    ),
    "ENTSOE_BACKOFF_FACTOR": dict(
        description="Backoff factor (in seconds) for the exponentially growing wait between retries.",
        level="debug",
        message_if_missing=f"{DEFAULT_BACKOFF_FACTOR} will be used as a default.",
    ),
    "ENTSOE_TIMEOUT": dict(
        description="Timeout (in whole seconds) for a request to ENTSO-E.",
        level="debug",
        message_if_missing=f"{DEFAULT_TIMEOUT} will be used as a default.",
    ),
}

entsoe_data_bp = Blueprint("entsoe", __name__, cli_group="entsoe")
entsoe_data_bp.cli.help = "ENTSO-E Data commands"


from .generation import day_ahead as day_ahead_generation  # noqa: E402,F401
from .prices import day_ahead as day_ahead_prices  # noqa: E402,F401
from .utils import install_token_redacting_log_filters  # noqa: E402

install_token_redacting_log_filters()

# Plugin automations were introduced after the oldest supported FlexMeasures release.
# Keep the CLI available when this plugin is installed alongside an older release.
try:
    from flexmeasures.data.automations import AutomationHandler  # noqa: E402
except ImportError:
    pass
else:
    from .generation.automation import EntsoeDayAheadGenerationImporter  # noqa: E402
    from .prices.automation import EntsoeDayAheadPriceImporter  # noqa: E402

    __automation_types__ = [
        AutomationHandler(
            type_id="entsoe-day-ahead-prices",
            display_name="ENTSO-E day-ahead prices",
            generator_class=EntsoeDayAheadPriceImporter,
            queue="ingestion",
            result_noun="price import",
        ),
        AutomationHandler(
            type_id="entsoe-day-ahead-generation",
            display_name="ENTSO-E day-ahead generation",
            generator_class=EntsoeDayAheadGenerationImporter,
            queue="ingestion",
            result_noun="generation import",
        ),
    ]
