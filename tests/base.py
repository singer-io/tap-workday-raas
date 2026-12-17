"""Shared configuration and expectations for Workday RaaS integration tests."""
import json
import os

from tap_tester.base_suite_tests.base_case import BaseCase


DEFAULT_REPORT_URL = (
    "https://wd2-impl-services1.workday.com/ccx/service/customreport2/"
    "talend_dpt1/tserrano/Customer_Invoice_Action_List"
    "?Company!WID=cb550da820584750aae8f807882fa79a&format=rss"
)

ACTIVE_JOB_PROFILES_REPORT_URL = (
    "https://wd2-impl-services1.workday.com/ccx/service/customreport2/"
    "talend_dpt1/QLIK_ISU_USER25/All_Active_Job_Profiles_-_Copy"
)
ACTIVE_JOB_PROFILES_REPORT_NAME = "All Active Job Profiles - Copy"


def load_edge_reports():
    raw_reports = os.getenv("TAP_WORKDAY_RAAS_EDGE_REPORTS")
    if not raw_reports:
        return []

    reports = json.loads(raw_reports)
    if not isinstance(reports, list) or not reports:
        raise ValueError(
            "TAP_WORKDAY_RAAS_EDGE_REPORTS must be a non-empty JSON array"
        )

    required = {"report_name", "report_url"}
    for report in reports:
        missing = required - set(report)
        if missing:
            raise ValueError(
                "Edge report is missing required keys: {}".format(
                    ", ".join(sorted(missing))
                )
            )
    return reports


class WorkdayRaasBaseTest(BaseCase):
    start_date = "2020-03-15T00:00:00Z"
    stream = "stitch_test_report"
    discovery_sample_size = 100

    @staticmethod
    def tap_name():
        return "tap-workday-raas"

    @staticmethod
    def get_type():
        return "platform.workday-raas"

    @classmethod
    def expected_metadata(cls):
        return {
            report["report_name"]: {
                cls.PRIMARY_KEYS: set(report.get("key_properties", [])),
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.RESPECTS_START_DATE: False,
                cls.AUTOMATIC_FIELDS: {"_sdc_extracted_at"},
            }
            for report in cls.integration_reports()
        }

    @staticmethod
    def get_credentials():
        return {
            "username": os.getenv("TAP_WORKDAY_RAAS_USERNAME"),
            "password": os.getenv("TAP_WORKDAY_RAAS_PASSWORD"),
        }

    def get_properties(self, original=True):
        return {
            "start_date": self.start_date,
            "username": os.getenv("TAP_WORKDAY_RAAS_USERNAME"),
            "reports": json.dumps([
                {
                    "report_url": report["report_url"],
                    "report_name": report["report_name"],
                    "key_properties": report.get("key_properties", []),
                }
                for report in self.integration_reports()
            ]),
        }

    @classmethod
    def integration_reports(cls, include_empty=False):
        reports = [
            {
                "report_name": cls.stream,
                "report_url": os.getenv(
                    "TAP_WORKDAY_RAAS_REPORT_URL",
                    DEFAULT_REPORT_URL,
                ),
            },
            {
                "report_name": ACTIVE_JOB_PROFILES_REPORT_NAME,
                "report_url": ACTIVE_JOB_PROFILES_REPORT_URL,
            },
        ]
        reports.extend(
            report
            for report in load_edge_reports()
            if include_empty or not report.get("expected_empty")
        )
        return reports

    @classmethod
    def populated_edge_reports(cls):
        return [
            report
            for report in load_edge_reports()
            if not report.get("expected_empty")
        ]

    @classmethod
    def empty_edge_reports(cls):
        return [
            report
            for report in load_edge_reports()
            if report.get("expected_empty")
        ]

    def expected_automatic_fields(self, stream=None):
        automatic_fields = {
            name: metadata.get(self.AUTOMATIC_FIELDS, set())
            for name, metadata in self.expected_metadata().items()
        }
        if stream:
            return automatic_fields[stream]
        return automatic_fields

