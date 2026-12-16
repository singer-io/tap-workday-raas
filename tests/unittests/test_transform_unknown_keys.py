import unittest
from tap_workday_raas.transform import WorkdayTransformer as Transformer


SCHEMA = {
    "type": "object",
    "properties": {
        "Worker_Documents": {
            "type": ["null", "array"],
            "items": {
                "type": ["null", "object"],
                "properties": {
                    "File_Name": {"type": ["null", "string"]},
                    "Upload_Date": {"type": ["null", "string"], "format": "date-time"},
                },
            },
        },
        "Review_Documents": {
            "type": ["null", "array"],
            "items": {
                "type": ["null", "object"],
                "properties": {
                    "File_Name": {"type": ["null", "string"]},
                    "Signature_Date": {"type": ["null", "string"], "format": "date-time"},
                },
            },
        },
    },
}


class TestUnknownNestedKeys(unittest.TestCase):
    """Keys absent from the schema must survive in nested objects (SAC-32816)"""

    def transform(self, record, schema=SCHEMA):
        with Transformer() as transformer:
            return transformer.transform(record, schema)

    def test_suffixed_keys_kept_in_nested_array_items(self):
        record = {
            "Worker_Documents": [{"File_Name": "a.pdf", "Upload_Date": "2026-01-09T19:02:52.663-08:00"}],
            "Review_Documents": [{"File_Name1": "b.pdf", "Document_Category1": "Other Documents",
                                  "Signature_Date": "2026-08-21"}],
        }
        result = self.transform(record)

        self.assertEqual(result["Worker_Documents"][0]["File_Name"], "a.pdf")
        self.assertEqual(result["Review_Documents"][0]["File_Name1"], "b.pdf")
        self.assertEqual(result["Review_Documents"][0]["Document_Category1"], "Other Documents")

    def test_known_keys_still_transformed(self):
        record = {"Review_Documents": [{"Signature_Date": "2026-08-21", "Extra": "x"}]}
        result = self.transform(record)

        self.assertEqual(result["Review_Documents"][0]["Signature_Date"], "2026-08-21T00:00:00.000000Z")

    def test_unknown_values_passed_through_unchanged(self):
        record = {"Review_Documents": [{"Nested_Unknown": {"a": [1, "2"]}}]}
        result = self.transform(record)

        self.assertEqual(result["Review_Documents"][0]["Nested_Unknown"], {"a": [1, "2"]})

    def test_unknown_top_level_keys_removed(self):
        record = {"Worker_Documents": [], "Not_In_Schema": "x"}
        result = self.transform(record)

        self.assertNotIn("Not_In_Schema", result)
        self.assertIn("Worker_Documents", result)

    def test_unknown_keys_kept_in_nested_object_column(self):
        schema = {"type": "object", "properties": {
            "Manager": {"type": ["null", "object"], "properties": {"Name": {"type": ["null", "string"]}}},
        }}
        result = self.transform({"Manager": {"Name": "A", "Name1": "B"}}, schema)

        self.assertEqual(result["Manager"], {"Name": "A", "Name1": "B"})

    def test_unselected_top_level_fields_still_filtered(self):
        mdata = {("properties", "Review_Documents"): {"selected": False}}
        with Transformer() as transformer:
            result = transformer.transform({"Review_Documents": [], "Worker_Documents": []}, SCHEMA, mdata)

        self.assertNotIn("Review_Documents", result)
        self.assertIn("Worker_Documents", result)
