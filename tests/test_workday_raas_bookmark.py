"""Test full-table state and repeated-sync behavior."""
import json

from base import WorkdayRaasBaseTest
from tap_tester import connections, menagerie, runner


class WorkdayRaasBookmarkTest(WorkdayRaasBaseTest):
    synced_records_1 = None
    synced_records_2 = None
    state_1 = None
    state_2 = None

    @staticmethod
    def name():
        return "tap_tester_workday_raas_bookmarks"

    @staticmethod
    def streams_to_selected_fields():
        return {}

    @staticmethod
    def _rows(synced_records, stream):
        rows = [
            message["data"]
            for message in synced_records.get(stream, {}).get("messages", [])
            if message.get("action") == "upsert"
        ]
        return [
            json.dumps(
                {
                    key: value
                    for key, value in row.items()
                    if key != "_sdc_extracted_at"
                },
                sort_keys=True,
                default=str,
            )
            for row in rows
        ]

    def setUp(self):
        if all([
            self.__class__.synced_records_1 is not None,
            self.__class__.synced_records_2 is not None,
            self.__class__.state_1 is not None,
            self.__class__.state_2 is not None,
        ]):
            return

        conn_id = connections.ensure_connection(self)
        catalogs = self.run_and_verify_check_mode(conn_id)
        self.perform_and_verify_table_and_field_selection(conn_id, catalogs)
        menagerie.set_state(conn_id, {})

        self.run_and_verify_sync_mode(conn_id)
        self.__class__.synced_records_1 = runner.get_records_from_target_output()
        self.__class__.state_1 = menagerie.get_state(conn_id)

        self.run_and_verify_sync_mode(conn_id)
        self.__class__.synced_records_2 = runner.get_records_from_target_output()
        self.__class__.state_2 = menagerie.get_state(conn_id)

    def test_full_table_does_not_write_bookmarks(self):
        for state in (self.state_1, self.state_2):
            self.assertIsNotNone(state)
            self.assertFalse(state.get("bookmarks"))
            self.assertIsNone(state.get("currently_syncing"))

    def test_full_table_repeats_the_complete_report(self):
        for stream in self.expected_stream_names():
            with self.subTest(stream=stream):
                rows_1 = self._rows(self.synced_records_1, stream)
                rows_2 = self._rows(self.synced_records_2, stream)

                self.assertGreater(len(rows_1), 0)
                self.assertEqual(rows_2, rows_1)


class WorkdayRaasEmptyReportTest(WorkdayRaasBaseTest):
    @staticmethod
    def name():
        return "tap_tester_workday_raas_empty_reports"

    @classmethod
    def expected_metadata(cls):
        return {
            report["report_name"]: {
                cls.PRIMARY_KEYS: set(),
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.RESPECTS_START_DATE: False,
            }
            for report in cls.empty_edge_reports()
        }

    @staticmethod
    def streams_to_selected_fields():
        return {}

    def get_properties(self, original=True):
        properties = super().get_properties(original)
        properties["reports"] = json.dumps([
            {
                "report_name": report["report_name"],
                "report_url": report["report_url"],
            }
            for report in self.empty_edge_reports()
        ])
        return properties

    def setUp(self):
        if not self.empty_edge_reports():
            self.skipTest("No empty supplemental live reports configured")

        conn_id = connections.ensure_connection(self)
        catalogs = self.run_and_verify_check_mode(conn_id)
        self.perform_and_verify_table_and_field_selection(conn_id, catalogs)
        menagerie.set_state(conn_id, {})
        self.counts = self.run_sync_mode(conn_id)
        self.state = menagerie.get_state(conn_id)

    def test_empty_reports_complete_without_records_or_bookmarks(self):
        expected_streams = {
            report["report_name"]
            for report in self.empty_edge_reports()
        }
        self.assertTrue(
            set(self.counts).issubset(expected_streams),
            "Unexpected streams replicated",
        )
        for stream in expected_streams:
            self.assertEqual(self.counts.get(stream, 0), 0)

        self.assertIsNotNone(self.state)
        self.assertFalse(self.state.get("bookmarks"))
        self.assertIsNone(self.state.get("currently_syncing"))
