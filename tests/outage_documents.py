"""Outage documents as ENTSO-E serves them (a ZIP file with an XML document per outage), to put through entsoe-py's parser."""

import io
import zipfile
from types import SimpleNamespace

import pandas as pd

BUSINESS_TYPES = {"planned": "A53", "unplanned": "A54"}


def format_time(time, seconds=False) -> str:
    return (
        pd.Timestamp(time)
        .tz_convert("UTC")
        .strftime("%Y-%m-%dT%H:%M:%SZ" if seconds else "%Y-%m-%dT%H:%MZ")
    )


def make_document(
    mrid,
    start,
    end,
    published,
    revision=1,
    kind="planned",
    unit="DOEL 4",
    nominal=1000,
    available=0,
    status="A05",
) -> SimpleNamespace:
    """Describe one outage of one unit, with the available capacity as one number, or one per equal part of the outage."""
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    parts = available if isinstance(available, list) else [available]
    step = (end - start) / len(parts)
    periods = "".join(f"""<Available_Period>
          <timeInterval><start>{format_time(start + i * step)}</start><end>{format_time(start + (i + 1) * step)}</end></timeInterval>
          <resolution>PT1M</resolution><Point><position>1</position><quantity>{quantity}</quantity></Point>
        </Available_Period>""" for i, quantity in enumerate(parts))
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
    <Unavailability_MarketDocument xmlns="urn:iec62325.351:tc57wg16:451-6:outagedocument:3:0">
      <mRID>{mrid}</mRID><revisionNumber>{revision}</revisionNumber><type>A80</type>
      <createdDateTime>{format_time(published, seconds=True)}</createdDateTime>
      <docStatus><value>{status}</value></docStatus>
      <TimeSeries>
        <mRID>1</mRID><businessType>{BUSINESS_TYPES[kind]}</businessType>
        <biddingZone_Domain.mRID codingScheme="A01">10YBE----------2</biddingZone_Domain.mRID>
        <quantity_Measure_Unit.name>MAW</quantity_Measure_Unit.name><curveType>A03</curveType>
        <production_RegisteredResource.mRID codingScheme="A01">22W-{unit}</production_RegisteredResource.mRID>
        <production_RegisteredResource.name>{unit} plant</production_RegisteredResource.name>
        <production_RegisteredResource.location.name>Belgium</production_RegisteredResource.location.name>
        <production_RegisteredResource.pSRType.psrType>B14</production_RegisteredResource.pSRType.psrType>
        <production_RegisteredResource.pSRType.powerSystemResources.mRID codingScheme="A01">22W-U</production_RegisteredResource.pSRType.powerSystemResources.mRID>
        <production_RegisteredResource.pSRType.powerSystemResources.name>{unit}</production_RegisteredResource.pSRType.powerSystemResources.name>
        <production_RegisteredResource.pSRType.powerSystemResources.nominalP unit="MAW">{nominal}</production_RegisteredResource.pSRType.powerSystemResources.nominalP>
        {periods}
      </TimeSeries>
    </Unavailability_MarketDocument>"""
    return SimpleNamespace(status=status, xml=xml)


def serve(documents, requested=None):
    """Return a replacement for the HTTP call of entsoe-py's client, serving the given documents by their status."""
    from entsoe.exceptions import NoMatchingDataError

    def _base_request(self, params, start, end):
        if requested is not None:
            requested.append((params, start, end))
        found = [d for d in documents if d.status == params["docStatus"]]
        if not found or params["offset"] > 0:
            raise NoMatchingDataError
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            for i, document in enumerate(found):
                archive.writestr(f"{i}.xml", document.xml)
        return SimpleNamespace(content=buffer.getvalue())

    return _base_request
