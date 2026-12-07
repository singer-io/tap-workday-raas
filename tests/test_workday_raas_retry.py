"""Integration test: retry and resume when the report download drops mid-stream.

Reproduces "Connection broken: IncompleteRead(505 bytes read, 7 more expected)"
against real Workday. Refer to SAC-32691. The connection's report_url points at a proxy on
127.0.0.1, started by this test, which forwards every request to Workday and
breaks the report download on chosen attempts: it announces a 512-byte chunk,
sends 505 bytes and closes the socket.

Each scenario syncs the report through tap-tester and compares the records the
target received against one clean baseline sync of the same report.
"""
import json
import logging
import os
import socket
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import requests
import tap_tester.connections as connections
import tap_tester.menagerie as menagerie
import tap_tester.runner as runner

import test_workday_raas_sync  # module import only, so its test case is not collected here again

# The report test_workday_raas_sync.py syncs. TAP_WORKDAY_RAAS_RETRY_REPORT_URL overrides it.
_SYNC_REPORT = json.loads(test_workday_raas_sync.WorkdayRaasSync.get_properties(None)["reports"])[0]
STREAM = _SYNC_REPORT["report_name"]
REPORT_URL = os.getenv("TAP_WORKDAY_RAAS_RETRY_REPORT_URL", _SYNC_REPORT["report_url"])
CHUNK = 512
SHORT_BY = 7
MAX_ATTEMPTS = 5


# ---------------------------------------------------------------------------
# Fault proxy
# ---------------------------------------------------------------------------

class _Fault:
    """What the proxy does to report requests in the current sync."""

    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self, mode="pass", attempts=(), status=None):
        with self.lock:
            self.mode = mode              # pass | drop | change | status
            self.attempts = set(attempts)  # report requests (1-based) the fault applies to
            self.status = status
            self.report_requests = 0
            self.discovery_sample_pending = False


FAULT = _Fault()
UPSTREAM = "{0.scheme}://{0.netloc}".format(urlsplit(REPORT_URL))


def _change_first_row(body):
    data = json.loads(body)
    entries = data.get("Report_Entry") or []
    if entries:
        row = entries[0]
        key = next((k for k, v in row.items() if isinstance(v, str)), None)
        if key:
            row[key] += " (changed)"
        else:
            row["fault_proxy_changed"] = "yes"
    return json.dumps(data).encode("utf-8")


class _ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        try:
            self._handle()
        except (BrokenPipeError, ConnectionResetError):
            pass  # discovery stops reading after its 100-row sample

    def _forward(self):
        headers = {k: v for k, v in self.headers.items() if k.lower() in ("authorization", "accept", "user-agent")}
        return requests.get(UPSTREAM + self.path, headers=headers, timeout=(30, None))

    def _safe_header_value(self, value, default="application/octet-stream"):
        sanitized = (value or default).replace("\r", "").replace("\n", "").replace("\x00", "").strip()
        return sanitized or default

    def _send_whole(self, status, body, content_type):
        self.send_response(status)
        self.send_header("Content-Type", self._safe_header_value(content_type))
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle(self):
        query = urlsplit(self.path).query
        if parse_qs(query, keep_blank_values=True).get("format") != ["json"]:
            # XSD download. Discovery follows it with a sample of the report,
            # which is not part of the sync and must not count as an attempt.
            if query == "xsds":
                with FAULT.lock:
                    FAULT.discovery_sample_pending = True
            resp = self._forward()
            self._send_whole(resp.status_code, resp.content, resp.headers.get("Content-Type", "text/xml"))
            return

        with FAULT.lock:
            if FAULT.discovery_sample_pending:
                FAULT.discovery_sample_pending = False
                attempt = None
            else:
                FAULT.report_requests += 1
                attempt = FAULT.report_requests
            mode, status = FAULT.mode, FAULT.status
            faulty = attempt in FAULT.attempts

        if mode == "status" and faulty:
            self._send_whole(status, "{} injected by fault proxy".format(status).encode(), "text/plain")
            return

        resp = self._forward()
        if resp.status_code != 200:
            self._send_whole(resp.status_code, resp.content, resp.headers.get("Content-Type", "text/plain"))
            return
        body = resp.content
        if mode == "change" and attempt and attempt > 1:
            body = _change_first_row(body)

        cut_at = None
        if mode in ("drop", "change") and faulty and len(body) > 2 * CHUNK + SHORT_BY:
            # Each later drop lands further in, so a resumed attempt gets past the rows it replays.
            cut_at = int(len(body) * min(0.9, 0.5 + 0.125 * (attempt - 1)))
        self._send_chunked(body, cut_at)

    def _send_chunked(self, body, cut_at):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        for offset in range(0, len(body), CHUNK):
            piece = body[offset:offset + CHUNK]
            if cut_at is not None and offset + len(piece) >= cut_at and len(piece) > SHORT_BY:
                self.wfile.write(b"%x\r\n" % len(piece) + piece[:len(piece) - SHORT_BY])
                self.wfile.flush()
                self.close_connection = True
                try:
                    self.connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                return
            self.wfile.write(b"%x\r\n%s\r\n" % (len(piece), piece))
        self.wfile.write(b"0\r\n\r\n")


class _QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        pass


class _LogCapture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


# ---------------------------------------------------------------------------
# Test
# ---------------------------------------------------------------------------

class WorkdayRaasRetry(unittest.TestCase):
    proxy = None
    baseline = None

    @classmethod
    def setUpClass(cls):
        missing = [v for v in ("TAP_WORKDAY_RAAS_USERNAME", "TAP_WORKDAY_RAAS_PASSWORD") if os.getenv(v) is None]
        if missing:
            raise Exception("set " + ", ".join(missing))
        cls.proxy = _QuietServer(("127.0.0.1", 0), _ProxyHandler)
        threading.Thread(target=cls.proxy.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.proxy.shutdown()
        cls.proxy.server_close()

    def name(self):
        return "tap_tester_workday_raas_retry"

    def get_type(self):
        return "platform.workday-raas"

    def tap_name(self):
        return "tap-workday-raas"

    def get_credentials(self):
        return {
            "username": os.getenv("TAP_WORKDAY_RAAS_USERNAME"),
            "password": os.getenv("TAP_WORKDAY_RAAS_PASSWORD"),
        }

    def get_properties(self):
        parts = urlsplit(REPORT_URL)
        proxied = "http://127.0.0.1:{}{}".format(self.proxy.server_address[1], parts.path)
        if parts.query:
            proxied += "?" + parts.query
        return {
            "start_date": "2020-03-15T00:00:00Z",
            "username": os.getenv("TAP_WORKDAY_RAAS_USERNAME"),
            "reports": json.dumps([{"report_url": proxied, "report_name": STREAM}]),
        }

    # -- helpers -------------------------------------------------------------

    def _sync(self, mode="pass", attempts=(), status=None):
        """Run check + sync with the given fault. Returns (succeeded, records, versions, activates, log)."""
        FAULT.reset()
        conn_id = connections.ensure_connection(self)
        check_job = runner.run_check_mode(self, conn_id)
        menagerie.verify_check_exit_status(self, menagerie.get_exit_status(conn_id, check_job), check_job)
        for catalog in menagerie.get_catalogs(conn_id):
            schema = menagerie.get_annotated_schema(conn_id, catalog["stream_id"])
            connections.select_catalog_and_fields_via_metadata(conn_id, catalog, schema)
        menagerie.set_state(conn_id, {})

        capture = _LogCapture()
        tap_tester_logger = logging.getLogger("tap-tester")
        tap_tester_logger.addHandler(capture)
        FAULT.reset(mode, attempts, status)
        try:
            sync_job = runner.run_sync_mode(self, conn_id)
            exit_status = menagerie.get_exit_status(conn_id, sync_job)
            succeeded = exit_status.get("tap_exit_status") == 0
        except Exception:  # tap-tester raises when the tap exits non-zero
            succeeded = False
        finally:
            tap_tester_logger.removeHandler(capture)

        records, versions, activates = [], set(), 0
        for batch in runner.get_all_batches_from_target(self):
            if batch.get("table_name") != STREAM:
                continue
            versions.add(batch.get("table_version"))
            for message in batch.get("messages", []):
                if message["action"] == "upsert":
                    row = {k: v for k, v in message["data"].items() if not k.startswith("_sdc_")}
                    records.append(json.dumps(row, sort_keys=True, default=str))
                elif message["action"] == "activate_version":
                    activates += 1
        versions.discard(None)
        return succeeded, records, versions, activates, "\n".join(capture.lines)

    def _baseline(self):
        cls = type(self)
        if cls.baseline is None:
            succeeded, records, versions, activates, _ = self._sync()
            self.assertTrue(succeeded, "baseline sync without a fault failed")
            self.assertGreaterEqual(len(records), 10, "report needs at least 10 rows for this test")
            cls.baseline = (records, activates)
            print("baseline: {} rows".format(len(records)))
        return cls.baseline

    def _assert_complete(self, result, expected_requests):
        succeeded, records, versions, activates, log = result
        baseline, baseline_activates = self._baseline()
        self.assertTrue(succeeded, "sync failed:\n" + log[-3000:])
        self.assertEqual(FAULT.report_requests, expected_requests)
        self.assertEqual(len(records), len(baseline), "row count differs from the baseline")
        self.assertEqual(records, baseline, "rows differ from the baseline (duplicated, lost or reordered)")
        self.assertLessEqual(len(versions), 1, "rows were sent under more than one table version")
        self.assertEqual(activates, baseline_activates)

    def _assert_clean_prefix(self, records):
        baseline, _ = self._baseline()
        self.assertEqual(records, baseline[:len(records)], "rows sent before the failure are not a clean prefix")

    # -- scenarios -----------------------------------------------------------

    def test_01_dropped_once_resumes_without_duplicates(self):
        self._baseline()
        result = self._sync("drop", {1})
        self._assert_complete(result, expected_requests=2)
        self.assertIn("IncompleteRead", result[4])
        self.assertIn("Resuming report", result[4])

    def test_02_dropped_twice_still_sends_each_row_once(self):
        self._baseline()
        self._assert_complete(self._sync("drop", {1, 2}), expected_requests=3)

    def test_03_dropped_every_attempt_fails_after_five(self):
        self._baseline()
        succeeded, records, _, _, log = self._sync("drop", range(1, MAX_ATTEMPTS + 2))
        self.assertFalse(succeeded)
        self.assertEqual(FAULT.report_requests, MAX_ATTEMPTS)
        self.assertIn("IncompleteRead", log)
        self._assert_clean_prefix(records)

    def test_04_changed_report_fails_without_duplicates(self):
        self._baseline()
        succeeded, records, _, _, log = self._sync("change", {1})
        self.assertFalse(succeeded)
        self.assertEqual(FAULT.report_requests, 2)
        self.assertIn("changed between attempts", log)
        self._assert_clean_prefix(records)

    def test_05_rate_limit_and_gateway_errors_are_retried(self):
        self._baseline()
        for status in (429, 503):
            with self.subTest(status=status):
                self._assert_complete(self._sync("status", {1}, status), expected_requests=2)

    def test_06_server_error_is_not_retried(self):
        self._baseline()
        succeeded, _, _, _, _ = self._sync("status", {1}, 500)
        self.assertFalse(succeeded)
        self.assertEqual(FAULT.report_requests, 1)
