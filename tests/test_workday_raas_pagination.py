"""Test that Workday RaaS reports are not truncated during sync."""
import base64
import json
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import Request, urlopen

from base import WorkdayRaasBaseTest
from tap_tester.base_suite_tests.pagination_test import PaginationTest


class WorkdayRaasPaginationTest(PaginationTest, WorkdayRaasBaseTest):
    @staticmethod
    def name():
        return "tap_tester_workday_raas_pagination"

    def streams_to_test(self):
        return self.expected_stream_names()

    def test_record_count_greater_than_page_limit(self):
        """Verify the target received every row in the non-paginated RaaS report."""
        config = self.get_properties()
        for report in json.loads(config["reports"]):
            with self.subTest(stream=report["report_name"]):
                parts = urlsplit(report["report_url"])
                query = [
                    (key, value)
                    for key, value in parse_qsl(parts.query, keep_blank_values=True)
                    if key != "format"
                ]
                query.append(("format", "json"))
                url = urlunsplit(parts._replace(query=urlencode(query)))
                credentials = self.get_credentials()
                authorization = base64.b64encode(
                    "{}:{}".format(
                        credentials["username"],
                        credentials["password"],
                    ).encode()
                ).decode()
                request = Request(
                    url,
                    headers={"Authorization": "Basic " + authorization},
                )
                with urlopen(request) as response:
                    source_count = len(
                        json.load(response).get("Report_Entry", [])
                    )

                self.assertGreater(source_count, 0)
                self.assertEqual(
                    self.record_count_by_stream.get(report["report_name"]),
                    source_count,
                )

    def test_configured_report_size_expectations(self):
        reports = self.populated_edge_reports()
        if not reports:
            self.skipTest("No populated supplemental live reports configured")

        for report in reports:
            count = self.record_count_by_stream.get(report["report_name"], 0)
            with self.subTest(stream=report["report_name"]):
                if report.get("expected_records") is not None:
                    self.assertEqual(count, report["expected_records"])
                if report.get("minimum_records") is not None:
                    self.assertGreaterEqual(count, report["minimum_records"])

    def test_no_duplicate_records(self):
        """RaaS reports have no guaranteed key; verify one target upsert per row."""
        for stream in self.streams_to_test():
            messages = self.synced_records.get(stream, {}).get("messages", [])
            upserts = [
                message for message in messages
                if message.get("action") == "upsert"
            ]
            self.assertEqual(
                len(upserts),
                self.record_count_by_stream.get(stream),
            )
