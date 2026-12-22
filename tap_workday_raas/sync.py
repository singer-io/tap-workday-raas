import hashlib
import itertools
import json
import time
import backoff
import requests
import singer
from singer import metadata, utils
from .transform import WorkdayTransformer as Transformer
from .client import stream_report
from .exceptions import WorkdayRaasReportChangedError
from .schema_utils import infer_schema_from_value

LOGGER = singer.get_logger()

_MAX_ATTEMPTS = 5
_RETRYABLE_STATUS_CODES = (429, 502, 503, 504)
_RETRYABLE_ERRORS = (
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
)


class _SentRecords:
    """Count and running sha256 of the records already written for one report."""

    def __init__(self):
        self.count = 0
        self._sha = hashlib.sha256()

    def add(self, record):
        self._sha.update(json.dumps(record, sort_keys=True, default=str).encode("utf-8"))
        self._sha.update(b"\n")
        self.count += 1

    def digest(self):
        return self._sha.digest()


def _is_permanent(exc):
    if isinstance(exc, requests.exceptions.HTTPError):
        return exc.response is None or exc.response.status_code not in _RETRYABLE_STATUS_CODES
    return not isinstance(exc, _RETRYABLE_ERRORS)


def _log_retry(details):
    report_url, _, sent, _ = details["args"]
    LOGGER.warning(
        'Report "%s" failed after %d rows (%s). Retrying in %.0f s, attempt %d of %d.',
        report_url,
        sent.count,
        details["exception"],
        details["wait"],
        details["tries"] + 1,
        _MAX_ATTEMPTS,
    )


def _skip_sent_records(records, sent, report_url):
    replayed = _SentRecords()
    for record in itertools.islice(records, sent.count):
        replayed.add(record)
    if replayed.count != sent.count or replayed.digest() != sent.digest():
        raise WorkdayRaasReportChangedError(
            f'Report "{report_url}" changed between attempts: its first {sent.count} rows no longer '
            "match the rows already sent, so the sync cannot resume without duplicating or losing rows."
        )
    LOGGER.info('Resuming report "%s" after the %d rows already sent.', report_url, sent.count)


@backoff.on_exception(
    backoff.expo,
    requests.exceptions.RequestException,
    giveup=_is_permanent,
    max_tries=_MAX_ATTEMPTS,
    factor=5,
    jitter=None,
    on_backoff=_log_retry,
)
def _write_report(report_url, auth_client, sent, write_record):
    """Stream the report and pass every record after the ones already sent to write_record.

    A retry requests the whole report again. Rows sent by an earlier attempt cannot be
    taken back downstream, so they are skipped, and only when they come back identical.
    """
    records = stream_report(report_url, auth_client)
    if sent.count:
        _skip_sent_records(records, sent, report_url)
    for record in records:
        sent.add(record)
        write_record(record)


def _is_emitted(mdata, prop):
    """Mirror the Transformer's top-level filtering: only deselected or unsupported fields are dropped."""
    breadcrumb = ("properties", prop)
    if metadata.get(mdata, breadcrumb, "inclusion") == "automatic":
        return True
    return not (
        metadata.get(mdata, breadcrumb, "selected") is False
        or metadata.get(mdata, breadcrumb, "inclusion") == "unsupported"
    )


def sync_report(report, stream, auth_client):
    report_url = report["report_url"]

    LOGGER.info('Syncing report "%s".', report_url)

    stream_version = int(time.time() * 1000)
    extraction_time = utils.now().isoformat()

    schema = stream.schema.to_dict()
    if "properties" not in schema:
        schema["properties"] = {}
    schema_properties = schema["properties"]
    mdata = metadata.to_map(stream.metadata)
    key_properties = metadata.get(mdata, (), "table-key-properties") or []

    singer.write_version(stream.tap_stream_id, stream_version)

    emitted_props = {prop for prop in schema_properties if _is_emitted(mdata, prop)}

    sent = _SentRecords()
    with Transformer() as transformer:

        def write_record(record):
            # Detect columns in the record that are not yet in the schema
            new_columns = set(record.keys()) - set(schema_properties.keys())
            if new_columns:
                for col in new_columns:
                    inferred = infer_schema_from_value(record[col])
                    schema_properties[col] = inferred
                    emitted_props.add(col)
                    LOGGER.info(
                        'Found new column "%s" in data not in schema. '
                        'Adding with inferred type: %s',
                        col, inferred
                    )
                # Re-emit the schema so the target knows about the new columns
                singer.write_schema(stream.tap_stream_id, schema, key_properties)

            to_write = transformer.transform(record, schema, mdata)

            # Selected columns missing from this particular record are emitted as null;
            # deselected or unsupported ones stay absent
            for prop in schema_properties:
                if prop in emitted_props and prop not in to_write:
                    to_write[prop] = None

            to_write["_sdc_extracted_at"] = extraction_time
            record_message = singer.RecordMessage(stream.tap_stream_id, to_write, version=stream_version)
            singer.write_message(record_message)

        _write_report(report_url, auth_client, sent, write_record)

    if sent.count == 0:
        LOGGER.info('Report "%s" returned 0 rows. Completing successfully with empty result set.', report_url)

    return sent.count
