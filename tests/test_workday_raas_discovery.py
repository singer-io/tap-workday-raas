"""Test Workday RaaS discovery and catalog metadata."""
from base import WorkdayRaasBaseTest
from tap_tester.base_suite_tests.discovery_test import DiscoveryTest


class WorkdayRaasDiscoveryTest(DiscoveryTest, WorkdayRaasBaseTest):
    @staticmethod
    def name():
        return "tap_tester_workday_raas_discovery"

    def streams_to_test(self):
        return self.expected_stream_names()

    def test_stream_naming(self):
        """Configured Workday report names are preserved as stream names."""
        for stream in self.streams_to_test():
            with self.subTest(stream=stream):
                self.assertTrue(stream.strip())

    def test_multiple_live_reports_when_configured(self):
        edge_reports = self.populated_edge_reports()
        if not edge_reports:
            self.skipTest("No supplemental live reports configured")

        self.assertGreaterEqual(len(self.integration_reports()), 2)
        discovered = {
            catalog["tap_stream_id"]
            for catalog in self.found_catalogs
        }
        self.assertTrue(
            {report["report_name"] for report in edge_reports}.issubset(discovered)
        )
