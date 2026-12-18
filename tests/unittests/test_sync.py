import json
import socket
import socketserver
import threading
import unittest
from unittest.mock import patch, MagicMock
import time

import requests
from urllib3.util import connection as urllib3_connection

from tap_workday_raas.client import (
    WorkdayBasicAuthClient,
    WorkdayOAuthClient,
    _KeepAliveAdapter,
    _keepalive_session,
    stream_report,
)
from tap_workday_raas.exceptions import WorkdayRaasReportChangedError
from tap_workday_raas.sync import sync_report
from tap_workday_raas.schema_utils import infer_schema_from_value


def _make_auth_client():
    """Return a WorkdayOAuthClient with fake test credentials."""
    client = WorkdayOAuthClient({
        "client_id": "test-client-id",
        "client_secret": "test-client-secret",
        "refresh_token": "test-refresh-token",
        "hostname": "test.workday.com",
        "tenant": "tenant",
    })
    client._access_token = "test-access-token"
    client._expires_at = time.monotonic() + 86400
    return client


# ---------------------------------------------------------------------------
# Tests for infer_schema_from_value
# ---------------------------------------------------------------------------

class TestInferSchemaType(unittest.TestCase):
    """Verify type inference used when expanding the schema during sync."""

    def test_none_returns_nullable_string(self):
        self.assertEqual(infer_schema_from_value(None), {"type": ["string", "null"]})

    def test_string_returns_nullable_string(self):
        self.assertEqual(infer_schema_from_value("hello"), {"type": ["string", "null"]})

    def test_bool_returns_nullable_boolean(self):
        self.assertEqual(infer_schema_from_value(True), {"type": ["boolean", "null"]})
        self.assertEqual(infer_schema_from_value(False), {"type": ["boolean", "null"]})

    def test_int_returns_nullable_number(self):
        self.assertEqual(infer_schema_from_value(42), {"type": ["number", "null"]})

    def test_float_returns_nullable_number(self):
        self.assertEqual(infer_schema_from_value(3.14), {"type": ["number", "null"]})

    def test_dict_returns_object(self):
        result = infer_schema_from_value({"k": "v"})
        self.assertEqual(result, {
            "type": "object",
            "properties": {"k": {"type": ["string", "null"]}}
        })

    def test_list_with_values_returns_array(self):
        result = infer_schema_from_value(["a"])
        self.assertEqual(result, {
            "type": "array",
            "items": {"type": ["string", "null"]}
        })

    def test_empty_list_returns_array_with_nullable_string_items(self):
        result = infer_schema_from_value([])
        self.assertEqual(result, {
            "type": "array",
            "items": {"type": ["string", "null"]}
        })


# ---------------------------------------------------------------------------
# Helper to build a fake Singer stream object
# ---------------------------------------------------------------------------

def _make_stream(tap_stream_id, schema, metadata_list=None):
    """Return a mock stream object that behaves like singer.catalog.CatalogEntry."""
    stream = MagicMock()
    stream.tap_stream_id = tap_stream_id

    schema_obj = MagicMock()
    schema_obj.to_dict.return_value = schema
    stream.schema = schema_obj

    if metadata_list is None:
        metadata_list = [{"breadcrumb": [], "metadata": {}}]
    stream.metadata = metadata_list
    return stream


# ---------------------------------------------------------------------------
# Tests for sync_report – schema evolution & null-filling
# ---------------------------------------------------------------------------

@patch("tap_workday_raas.sync.singer")
@patch("tap_workday_raas.sync.stream_report")
class TestSyncReportSchemaEvolution(unittest.TestCase):
    """Ensure sync_report dynamically expands the schema for new columns
    and fills null for missing columns."""

    def _default_report(self):
        return {"report_url": "http://fake", "report_name": "test_report"}

    # -----------------------------------------------------------------------
    # AC-3: Data in a previously-empty column flows through without error
    # -----------------------------------------------------------------------

    def test_new_column_in_record_triggers_schema_re_emit(self, mock_stream_report, mock_singer):
        """When a record contains a column not in the original schema,
        write_schema should be called again with the expanded schema."""
        schema = {
            "type": "object",
            "properties": {
                "col_a": {"type": ["string", "null"]},
            }
        }
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([
            {"col_a": "v1", "col_new": "surprise"},
        ])

        sync_report(self._default_report(), stream, _make_auth_client())

        # write_schema must be called with the expanded schema
        schema_calls = [c for c in mock_singer.write_schema.call_args_list]
        self.assertTrue(len(schema_calls) >= 1, "write_schema should be called for new columns")

        # The last schema emitted should include both col_a and col_new
        last_schema = schema_calls[-1][0][1]  # positional arg: schema dict
        self.assertIn("col_a", last_schema["properties"])
        self.assertIn("col_new", last_schema["properties"])

    def test_new_column_included_in_output_record(self, mock_stream_report, mock_singer):
        """The new column's value must appear in the emitted record."""
        schema = {
            "type": "object",
            "properties": {
                "col_a": {"type": ["string", "null"]},
            }
        }
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([
            {"col_a": "v1", "col_new": "surprise"},
        ])

        sync_report(self._default_report(), stream, _make_auth_client())

        # RecordMessage is called with (tap_stream_id, record_dict, version=...)
        rm_calls = mock_singer.RecordMessage.call_args_list
        self.assertEqual(len(rm_calls), 1)
        record = rm_calls[0][0][1]  # second positional arg = record dict
        self.assertEqual(record["col_new"], "surprise")

    # -----------------------------------------------------------------------
    # AC-2: Columns with all-null values are included in output
    # -----------------------------------------------------------------------

    def test_missing_schema_columns_filled_with_null(self, mock_stream_report, mock_singer):
        """If a record is missing a column defined in the schema, the output
        record should have that column set to None."""
        schema = {
            "type": "object",
            "properties": {
                "col_a": {"type": ["string", "null"]},
                "col_b": {"type": ["string", "null"]},
                "col_c": {"type": ["number", "null"]},
            }
        }
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([
            {"col_a": "only_a"},  # col_b and col_c are missing
        ])

        sync_report(self._default_report(), stream, _make_auth_client())

        rm_calls = mock_singer.RecordMessage.call_args_list
        self.assertEqual(len(rm_calls), 1)
        record = rm_calls[0][0][1]  # second positional arg = record dict
        self.assertIn("col_b", record)
        self.assertIsNone(record["col_b"])
        self.assertIn("col_c", record)
        self.assertIsNone(record["col_c"])

    # -----------------------------------------------------------------------
    # Schema is NOT re-emitted when no new columns appear
    # -----------------------------------------------------------------------

    def test_no_schema_re_emit_when_no_new_columns(self, mock_stream_report, mock_singer):
        """write_schema should not be called during sync if all record
        columns are already in the schema."""
        schema = {
            "type": "object",
            "properties": {
                "col_a": {"type": ["string", "null"]},
                "col_b": {"type": ["number", "null"]},
            }
        }
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([
            {"col_a": "v1", "col_b": 42},
        ])

        sync_report(self._default_report(), stream, _make_auth_client())

        mock_singer.write_schema.assert_not_called()

    # -----------------------------------------------------------------------
    # Multiple records – new column appears mid-stream
    # -----------------------------------------------------------------------

    def test_new_column_mid_stream(self, mock_stream_report, mock_singer):
        """A new column appearing in the second record triggers a schema
        re-emit. Already-emitted records cannot be backfilled."""
        schema = {
            "type": "object",
            "properties": {
                "col_a": {"type": ["string", "null"]},
            }
        }
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([
            {"col_a": "v1"},
            {"col_a": "v2", "col_late": "appeared"},
        ])

        sync_report(self._default_report(), stream, _make_auth_client())

        # write_schema should have been called once (when col_late first appeared)
        self.assertEqual(mock_singer.write_schema.call_count, 1)

        # Both records should be written
        rm_calls = mock_singer.RecordMessage.call_args_list
        self.assertEqual(len(rm_calls), 2)

        # First record: col_a should be there
        first_record = rm_calls[0][0][1]
        self.assertIn("col_a", first_record)

        # Second record: col_late should have its value, col_a present too
        second_record = rm_calls[1][0][1]
        self.assertEqual(second_record["col_late"], "appeared")
        self.assertIn("col_a", second_record)

    # -----------------------------------------------------------------------
    # Multiple new columns at once
    # -----------------------------------------------------------------------

    def test_multiple_new_columns_in_one_record(self, mock_stream_report, mock_singer):
        """Multiple new columns in a single record are all captured."""
        schema = {
            "type": "object",
            "properties": {
                "col_a": {"type": ["string", "null"]},
            }
        }
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([
            {"col_a": "v1", "new1": "x", "new2": 99, "new3": True},
        ])

        sync_report(self._default_report(), stream, _make_auth_client())

        rm_calls = mock_singer.RecordMessage.call_args_list
        record = rm_calls[0][0][1]
        self.assertEqual(record["new1"], "x")
        self.assertEqual(record["new2"], 99)
        # bool True should pass through
        self.assertIn("new3", record)

    # -----------------------------------------------------------------------
    # Return value = record count
    # -----------------------------------------------------------------------

    def test_returns_record_count(self, mock_stream_report, mock_singer):
        """sync_report should return the total number of records processed."""
        schema = {
            "type": "object",
            "properties": {"col_a": {"type": ["string", "null"]}}
        }
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([
            {"col_a": "v1"},
            {"col_a": "v2"},
            {"col_a": "v3"},
        ])

        count = sync_report(self._default_report(), stream, _make_auth_client())
        self.assertEqual(count, 3)

    # -----------------------------------------------------------------------
    # _sdc_extracted_at is always present
    # -----------------------------------------------------------------------

    def test_sdc_extracted_at_present(self, mock_stream_report, mock_singer):
        """Every output record should include _sdc_extracted_at."""
        schema = {
            "type": "object",
            "properties": {"col_a": {"type": ["string", "null"]}}
        }
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([{"col_a": "v1"}])

        sync_report(self._default_report(), stream, _make_auth_client())

        rm_calls = mock_singer.RecordMessage.call_args_list
        record = rm_calls[0][0][1]
        self.assertIn("_sdc_extracted_at", record)

    # -----------------------------------------------------------------------
    # Null-fill respects field selection
    # -----------------------------------------------------------------------

    def test_null_fill_skips_deselected_and_unsupported_fields(self, mock_stream_report, mock_singer):
        """Only selected, automatic and unset-selection fields are null-filled."""
        schema = {
            "type": "object",
            "properties": {
                "sel": {"type": ["string", "null"]},
                "auto": {"type": ["string", "null"]},
                "unset": {"type": ["string", "null"]},
                "desel": {"type": ["string", "null"]},
                "unsup": {"type": ["string", "null"]},
            }
        }
        mdata = [
            {"breadcrumb": [], "metadata": {}},
            {"breadcrumb": ["properties", "sel"], "metadata": {"inclusion": "available", "selected": True}},
            {"breadcrumb": ["properties", "auto"], "metadata": {"inclusion": "automatic", "selected": False}},
            {"breadcrumb": ["properties", "unset"], "metadata": {"inclusion": "available"}},
            {"breadcrumb": ["properties", "desel"], "metadata": {"inclusion": "available", "selected": False}},
            {"breadcrumb": ["properties", "unsup"], "metadata": {"inclusion": "unsupported"}},
        ]
        stream = _make_stream("test", schema, mdata)
        mock_stream_report.return_value = iter([{"desel": "x"}])

        sync_report(self._default_report(), stream, _make_auth_client())

        record = mock_singer.RecordMessage.call_args_list[0][0][1]
        self.assertEqual(
            record,
            {"sel": None, "auto": None, "unset": None, "_sdc_extracted_at": record["_sdc_extracted_at"]},
        )

    # -----------------------------------------------------------------------
    # Inferred type for new columns is correct
    # -----------------------------------------------------------------------

    def test_inferred_type_for_new_string_column(self, mock_stream_report, mock_singer):
        """A new string column should be inferred as nullable string."""
        schema = {"type": "object", "properties": {}}
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([{"new_str": "hello"}])

        sync_report(self._default_report(), stream, _make_auth_client())

        schema_call = mock_singer.write_schema.call_args_list[-1]
        emitted_schema = schema_call[0][1]
        self.assertEqual(
            emitted_schema["properties"]["new_str"],
            {"type": ["string", "null"]}
        )

    def test_inferred_type_for_new_numeric_column(self, mock_stream_report, mock_singer):
        """A new numeric column should be inferred as nullable number."""
        schema = {"type": "object", "properties": {}}
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([{"new_num": 42}])

        sync_report(self._default_report(), stream, _make_auth_client())

        schema_call = mock_singer.write_schema.call_args_list[-1]
        emitted_schema = schema_call[0][1]
        self.assertEqual(
            emitted_schema["properties"]["new_num"],
            {"type": ["number", "null"]}
        )

    def test_inferred_type_for_new_none_column(self, mock_stream_report, mock_singer):
        """A new column whose first value is None should default to nullable string."""
        schema = {"type": "object", "properties": {}}
        stream = _make_stream("test", schema)
        mock_stream_report.return_value = iter([{"new_null": None}])

        sync_report(self._default_report(), stream, _make_auth_client())

        schema_call = mock_singer.write_schema.call_args_list[-1]
        emitted_schema = schema_call[0][1]
        self.assertEqual(
            emitted_schema["properties"]["new_null"],
            {"type": ["string", "null"]}
        )


# ---------------------------------------------------------------------------
# Tests for sync_report – resuming a report after a dropped connection
# ---------------------------------------------------------------------------

def _drop():
    return requests.exceptions.ChunkedEncodingError(
        "Connection broken: IncompleteRead(505 bytes read, 7 more expected)"
    )


def _failing_report(records, exc=None):
    """Yield records, then fail the way a dropped report download does."""
    yield from records
    raise exc or _drop()


def _http_error(status_code):
    response = requests.Response()
    response.status_code = status_code
    return requests.exceptions.HTTPError("{} error".format(status_code), response=response)


def _rows(n):
    return [{"id": str(i)} for i in range(n)]


@patch("time.sleep")
@patch("tap_workday_raas.sync.singer")
@patch("tap_workday_raas.sync.stream_report")
class TestSyncReportResume(unittest.TestCase):

    def _sync(self):
        stream = _make_stream("test", {"type": "object", "properties": {"id": {"type": ["string", "null"]}}})
        return sync_report({"report_url": "http://fake", "report_name": "test_report"}, stream,
                           _make_auth_client())

    @staticmethod
    def _written_ids(mock_singer):
        return [c[0][1]["id"] for c in mock_singer.RecordMessage.call_args_list]

    def test_identical_replay_resumes_without_duplicates(self, mock_stream_report, mock_singer, _sleep):
        rows = _rows(5)
        mock_stream_report.side_effect = [_failing_report(rows[:2]), iter(rows)]

        count = self._sync()

        self.assertEqual(count, 5)
        self.assertEqual(self._written_ids(mock_singer), ["0", "1", "2", "3", "4"])
        mock_singer.write_version.assert_called_once()
        version = mock_singer.write_version.call_args[0][1]
        self.assertEqual({c[1]["version"] for c in mock_singer.RecordMessage.call_args_list}, {version})

    def test_changed_replay_raises_without_sending_more_rows(self, mock_stream_report, mock_singer, _sleep):
        rows = _rows(5)
        changed = [{"id": "0"}, {"id": "1", "status": "edited"}] + rows[2:]
        mock_stream_report.side_effect = [_failing_report(rows[:2]), iter(changed)]

        with self.assertRaises(WorkdayRaasReportChangedError):
            self._sync()

        self.assertEqual(self._written_ids(mock_singer), ["0", "1"])

    def test_shorter_replay_raises(self, mock_stream_report, mock_singer, _sleep):
        rows = _rows(5)
        mock_stream_report.side_effect = [_failing_report(rows[:3]), iter(rows[:2])]

        with self.assertRaises(WorkdayRaasReportChangedError):
            self._sync()

        self.assertEqual(self._written_ids(mock_singer), ["0", "1", "2"])

    def test_failure_before_first_row_is_retried(self, mock_stream_report, mock_singer, _sleep):
        rows = _rows(3)
        mock_stream_report.side_effect = [
            _failing_report([], requests.exceptions.ConnectionError("Connection refused")),
            iter(rows),
        ]

        self.assertEqual(self._sync(), 3)
        self.assertEqual(self._written_ids(mock_singer), ["0", "1", "2"])

    def test_second_drop_after_resume_still_sends_each_row_once(self, mock_stream_report, mock_singer, _sleep):
        rows = _rows(6)
        mock_stream_report.side_effect = [
            _failing_report(rows[:2]),
            _failing_report(rows[:4]),
            iter(rows),
        ]

        self.assertEqual(self._sync(), 6)
        self.assertEqual(self._written_ids(mock_singer), [str(i) for i in range(6)])

    def test_drop_during_replay_is_retried(self, mock_stream_report, mock_singer, _sleep):
        rows = _rows(5)
        mock_stream_report.side_effect = [
            _failing_report(rows[:3]),
            _failing_report(rows[:1]),
            iter(rows),
        ]

        self.assertEqual(self._sync(), 5)
        self.assertEqual(self._written_ids(mock_singer), [str(i) for i in range(5)])

    def test_rate_limit_and_gateway_errors_are_retried(self, mock_stream_report, mock_singer, _sleep):
        for status_code in (429, 502, 503, 504):
            with self.subTest(status_code=status_code):
                mock_singer.reset_mock()
                mock_stream_report.reset_mock()
                mock_stream_report.side_effect = [
                    _failing_report([], _http_error(status_code)),
                    iter(_rows(2)),
                ]

                self.assertEqual(self._sync(), 2)
                self.assertEqual(mock_stream_report.call_count, 2)

    def test_other_http_errors_are_not_retried(self, mock_stream_report, mock_singer, _sleep):
        errors = [_http_error(400), _http_error(404), _http_error(500),
                  requests.exceptions.HTTPError("500 Server Error")]
        for error in errors:
            with self.subTest(error=str(error)):
                mock_stream_report.reset_mock()
                mock_stream_report.side_effect = [_failing_report([], error), iter(_rows(2))]

                with self.assertRaises(requests.exceptions.HTTPError):
                    self._sync()
                self.assertEqual(mock_stream_report.call_count, 1)

    def test_retries_exhausted_raises_after_five_attempts(self, mock_stream_report, mock_singer, sleep):
        mock_stream_report.side_effect = lambda *a, **kw: _failing_report(_rows(1))

        with self.assertRaises(requests.exceptions.ChunkedEncodingError):
            self._sync()

        self.assertEqual(mock_stream_report.call_count, 5)
        self.assertEqual(self._written_ids(mock_singer), ["0"])
        mock_singer.write_version.assert_called_once()
        self.assertEqual([c[0][0] for c in sleep.call_args_list], [5, 10, 20, 40])


class _ChunkedReportServer(socketserver.ThreadingTCPServer):
    """Serves one JSON body with chunked encoding; the first response breaks mid-chunk."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, body, drop_after_chunks):
        super().__init__(("127.0.0.1", 0), _ChunkedReportHandler)
        self.body = body
        self.drop_after_chunks = drop_after_chunks
        self.requests_served = 0
        self.response_delay = 0


class _ChunkedReportHandler(socketserver.StreamRequestHandler):

    def handle(self):
        while self.rfile.readline() not in (b"\r\n", b"\n", b""):
            pass
        server = self.server
        server.requests_served += 1
        drop = server.requests_served == 1
        threading.Event().wait(server.response_delay)
        self.wfile.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                         b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
        body = server.body
        for n, start in enumerate(range(0, len(body), 512)):
            chunk = body[start:start + 512]
            if drop and n == server.drop_after_chunks:
                # Promise 512 bytes, deliver 505, hang up: the error seen in production
                self.wfile.write(b"200\r\n" + chunk[:505])
                return
            self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
        self.wfile.write(b"0\r\n\r\n")


@patch("time.sleep")
@patch("tap_workday_raas.sync.singer")
class TestSyncReportResumeOverHttp(unittest.TestCase):
    """Real requests, urllib3 and ijson against a local server that drops the connection."""

    def setUp(self):
        rows = [{"id": str(i), "amount": i * 1.5} for i in range(2000)]
        self.server = _ChunkedReportServer(json.dumps({"Report_Entry": rows}).encode(), drop_after_chunks=40)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = "http://127.0.0.1:{}/report".format(self.server.server_address[1])

    def test_dropped_connection_resumes_without_duplicates(self, mock_singer, _sleep):
        stream = _make_stream("test", {"type": "object", "properties": {
            "id": {"type": ["string", "null"]}, "amount": {"type": ["number", "null"]}}})
        auth_client = WorkdayBasicAuthClient({"username": "user", "password": "secret"})

        with self.assertLogs(level="WARNING") as logs:
            count = sync_report({"report_url": self.url}, stream, auth_client)

        self.assertIn("IncompleteRead(505 bytes read, 7 more expected)", "\n".join(logs.output))
        self.assertEqual(self.server.requests_served, 2)
        self.assertEqual(count, 2000)
        ids = [c[0][1]["id"] for c in mock_singer.RecordMessage.call_args_list]
        self.assertEqual(ids, [str(i) for i in range(2000)])

    def test_slow_first_response_is_not_retried(self, mock_singer, sleep):
        self.server.drop_after_chunks = None
        self.server.response_delay = 0.1
        session_get = requests.Session.get

        def get_with_short_read_timeout(session, *args, **kwargs):
            connect_timeout, read_timeout = kwargs["timeout"]
            # Finite limits are shortened so a regression fails without a long wait.
            if read_timeout is not None:
                kwargs["timeout"] = (connect_timeout, 0.01)
            return session_get(session, *args, **kwargs)

        stream = _make_stream("test", {"type": "object", "properties": {
            "id": {"type": ["string", "null"]}, "amount": {"type": ["number", "null"]}}})
        auth_client = WorkdayBasicAuthClient({"username": "user", "password": "secret"})

        with patch("tap_workday_raas.client.requests.Session.get", autospec=True,
                   side_effect=get_with_short_read_timeout):
            count = sync_report({"report_url": self.url}, stream, auth_client)

        self.assertEqual(self.server.requests_served, 1)
        self.assertEqual(count, 2000)
        ids = [c[0][1]["id"] for c in mock_singer.RecordMessage.call_args_list]
        self.assertEqual(ids, [str(i) for i in range(2000)])
        mock_singer.write_version.assert_called_once()
        sleep.assert_not_called()


class TestReportRequestTimeout(unittest.TestCase):

    @patch("tap_workday_raas.client.requests.Session.get")
    def test_report_request_limits_connect_but_not_read(self, mock_get):
        mock_get.return_value.status_code = 200
        mock_get.return_value.ok = True
        mock_get.return_value.iter_content.return_value = iter([b'{"Report_Entry": []}'])

        list(stream_report("http://fake", WorkdayBasicAuthClient({"username": "user", "password": "secret"})))

        self.assertEqual(mock_get.call_args[1]["timeout"], (30, None))


class TestReportKeepAlive(unittest.TestCase):
    """Workday is silent while it builds a report; keepalive keeps that connection open."""

    def test_report_connection_enables_keepalive(self):
        server = _ChunkedReportServer(json.dumps({"Report_Entry": [{"id": "1"}]}).encode(), drop_after_chunks=None)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = "http://127.0.0.1:{}/report".format(server.server_address[1])
        idle_option = getattr(socket, "TCP_KEEPIDLE", None) or socket.TCP_KEEPALIVE
        create_connection = urllib3_connection.create_connection
        seen = []

        def create_and_inspect(*args, **kwargs):
            sock = create_connection(*args, **kwargs)
            seen.append({
                "keepalive": bool(sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE)),
                "idle": sock.getsockopt(socket.IPPROTO_TCP, idle_option),
                "interval": sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL),
                "probes": sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT),
                "nodelay": bool(sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)),
            })
            return sock

        with patch.object(urllib3_connection, "create_connection", side_effect=create_and_inspect):
            records = list(stream_report(url, WorkdayBasicAuthClient({"username": "user", "password": "secret"})))

        self.assertEqual(records, [{"id": "1"}])
        self.assertEqual(seen, [{"keepalive": True, "idle": 60, "interval": 30, "probes": 5, "nodelay": True}])

    def test_https_reports_use_the_keepalive_adapter(self):
        session = _keepalive_session()
        self.addCleanup(session.close)

        adapter = session.get_adapter("https://services1.wd12.myworkday.com/ccx/service/customreport2/t/r")

        self.assertIsInstance(adapter, _KeepAliveAdapter)
