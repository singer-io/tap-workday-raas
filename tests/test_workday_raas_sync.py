"""Canary coverage for Workday RaaS discovery and full-table sync."""
import json
import os

from base import (
    ACTIVE_JOB_PROFILES_REPORT_NAME,
    ACTIVE_JOB_PROFILES_REPORT_URL,
    WorkdayRaasBaseTest,
)
from tap_tester.base_suite_tests.sync_canary_test import SyncCanaryTest


DEFAULT_REPORT_URL = (
    "https://wd2-impl-services1.workday.com/ccx/service/customreport2/"
    "talend_dpt1/tserrano/Customer_Invoice_Action_List"
    "?Company!WID=cb550da820584750aae8f807882fa79a&format=rss"
)


class WorkdayRaasSync(SyncCanaryTest, WorkdayRaasBaseTest):
    """Minimal live smoke test; detailed behavior is covered by standard suites."""

    @staticmethod
    def name():
        return "tap_tester_workday_raas_sync_canary"

    def streams_to_test(self):
        return self.expected_stream_names()

    # The retry integration test imports this configuration to build its proxy.
    @staticmethod
    def get_properties(_original=True):
        return {
            "start_date": "2020-03-15T00:00:00Z",
            "username": os.getenv("TAP_WORKDAY_RAAS_USERNAME"),
            "reports": json.dumps([
                {
                    "report_url": os.getenv(
                        "TAP_WORKDAY_RAAS_REPORT_URL",
                        DEFAULT_REPORT_URL,
                    ),
                    "report_name": "stitch_test_report",
                },
                {
                    "report_url": ACTIVE_JOB_PROFILES_REPORT_URL,
                    "report_name": ACTIVE_JOB_PROFILES_REPORT_NAME,
                },
            ]),
        }
