"""Test that all discovered fields are selected and replicated."""
from base import WorkdayRaasBaseTest
from tap_tester import menagerie
from tap_tester.base_suite_tests.all_fields_test import AllFieldsTest


class WorkdayRaasAllFieldsTest(AllFieldsTest, WorkdayRaasBaseTest):
    EXTRA_FIELDS = {}

    def setUp(self):
        self.__class__.EXTRA_FIELDS = {
            stream: {"_sdc_extracted_at"}
            for stream in self.expected_stream_names()
        }
        super().setUp()

    @staticmethod
    def name():
        return "tap_tester_workday_raas_all_fields"

    def streams_to_test(self):
        return self.expected_stream_names()

    def test_required_live_fields_are_replicated(self):
        reports = self.populated_edge_reports()
        if not reports:
            self.skipTest("No populated supplemental live reports configured")

        for report in reports:
            stream = report["report_name"]
            messages = self.synced_records.get(stream, {}).get("messages", [])
            rows = [
                message["data"]
                for message in messages
                if message.get("action") == "upsert"
            ]
            fields = set().union(*(set(row) for row in rows)) if rows else set()

            for field in report.get("required_fields", []):
                with self.subTest(stream=stream, field=field):
                    self.assertIn(field, fields)

            for field_path in report.get("required_nested_fields", []):
                with self.subTest(stream=stream, field=field_path):
                    self.assertTrue(
                        any(
                            self._has_path(row, field_path.split("."))
                            for row in rows
                        )
                    )

    def test_late_live_fields_are_replicated(self):
        late_fields = {
            report["report_name"]: report.get("late_fields", [])
            for report in self.populated_edge_reports()
            if report.get("late_fields")
        }
        if not late_fields:
            self.skipTest("No late-field supplemental reports configured")

        for stream, fields in late_fields.items():
            catalog = next(
                catalog
                for catalog in self.found_catalogs
                if catalog["stream_name"] == stream
            )
            discovered_schema = menagerie.get_annotated_schema(
                self.conn_id,
                catalog["stream_id"],
            )["annotated-schema"]
            self.assertFalse(
                set(fields).intersection(
                    discovered_schema.get("properties", {})
                )
            )
            self.assertTrue(
                set(fields).issubset(self.actual_fields.get(stream, set()))
            )

    @staticmethod
    def _has_path(value, path):
        if isinstance(value, list):
            return any(
                WorkdayRaasAllFieldsTest._has_path(item, path)
                for item in value
            )
        if not path:
            return True
        return (
            isinstance(value, dict)
            and path[0] in value
            and WorkdayRaasAllFieldsTest._has_path(value[path[0]], path[1:])
        )
