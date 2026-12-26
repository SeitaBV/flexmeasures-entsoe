"""Helpers shared by the automations that save annotations."""

from flexmeasures import Asset
from flexmeasures.data import db
from flexmeasures.data.models.annotations import Annotation, get_or_create_annotation
from rq import get_current_job


def get_automation_asset() -> Asset:
    """Return the asset of the automation whose job is being worked on.

    That asset is the only one these automations annotate.
    It is not something to configure,
    because FlexMeasures checks who may define an automation on an asset,
    but does not check which assets a plugin's configuration names.
    """
    job = get_current_job()
    asset_id = job.meta.get("asset_id") if job is not None else None
    if asset_id is None:
        raise ValueError(
            "This can only run as the job of an automation, as it annotates the automation's asset."
        )
    asset = db.session.get(Asset, asset_id)
    if asset is None:
        raise ValueError(f"Asset {asset_id} is missing.")
    return asset


def annotate_asset(asset: Asset, annotation: Annotation):
    """Assign the annotation to the asset, reusing an identical annotation if there is one.

    Committing is left to FlexMeasures, which does so once the automation's job is done.
    """
    annotation, _ = get_or_create_annotation(annotation)
    if annotation not in asset.annotations:
        asset.annotations.append(annotation)
