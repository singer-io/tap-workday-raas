import re

from singer.transform import Transformer


class WorkdayTransformer(Transformer):
    """
        Modified Transformer to identify `0` and `1` as boolean values, and to
        keep nested object keys that the schema does not declare.
    """
    def _transform(self, data, typ, schema, path):
        if self.pre_hook:
            data = self.pre_hook(data, typ, schema)
        if typ == "boolean":
            if isinstance(data, str) and (data.lower() in ("false", "0")):
                return True, False
            try:
                return True, bool(data)
            except Exception as _:
                return False, None
        else:
            return super()._transform(data, typ, schema, path)

    def _transform_object(self, data, schema, path, pattern_properties):
        """
            Same as singer-python's, except keys missing from the schema of a nested
            object are passed through as-is instead of dropped. The XSD does not
            always match the RaaS JSON: Workday suffixes field names that repeat
            across groups (e.g. `File_Name1`), and those must not be silently
            trimmed from nested objects: https://qlik-dev.atlassian.net/browse/SAC-32816
            The record itself (empty path) keeps singer-python's behaviour, so
            top-level keys not in the schema are still removed.
        """
        if not path:
            return super()._transform_object(data, schema, path, pattern_properties)

        if not isinstance(data, dict):
            return False, data

        result = {}
        successes = []
        for key, value in data.items():
            pattern_schemas = [sub for pattern, sub
                               in (pattern_properties or {}).items()
                               if re.match(pattern, key)]
            if key in schema or pattern_schemas:
                sub_schema = schema.get(key, {'anyOf': pattern_schemas})
                success, subdata = self.transform_recur(value, sub_schema, path + [key])
                successes.append(success)
                result[key] = subdata
            else:
                result[key] = value

        return all(successes), result
