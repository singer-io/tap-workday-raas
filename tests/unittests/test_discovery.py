import time
import unittest
from datetime import timedelta
from unittest.mock import patch, MagicMock
from xml.etree import ElementTree
import requests

from tap_workday_raas import discover
from tap_workday_raas.client import WorkdayOAuthClient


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


def _oauth_config(reports_json=None):
    """Return an OAuth config dict with fake credentials."""
    return {
        "tenant": "test-tenant",
        "hostname": "test.workday.com",
        "client_id": "test-client-id",
        "client_secret": "test-client-secret",
        "refresh_token": "test-refresh-token",
        "reports": reports_json or "[]",
    }


xsd = """<?xml version="1.0" encoding="UTF-8"?>
<xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:wd="urn:com.workday.report/Stitch_Testing_2" xmlns:nyw="urn:com.netyourwork/aod" elementFormDefault="qualified" attributeFormDefault="qualified" targetNamespace="urn:com.workday.report/Stitch_Testing_2">
    <xsd:element name="Report_Data" type="wd:Report_DataType"/>
    <xsd:simpleType name="RichText">
        <xsd:restriction base="xsd:string"/>
    </xsd:simpleType>
    <xsd:complexType name="Candidate_Details_groupType">
        <xsd:sequence>
            <xsd:element name="Employee" type="xsd:string" minOccurs="0"/>
            <xsd:element name="Willing_To_Travel" type="xsd:string" minOccurs="0"/>
            <xsd:element name="Potential" type="xsd:string" minOccurs="0"/>
        </xsd:sequence>
    </xsd:complexType>
    <xsd:complexType name="Report_EntryType">
        <xsd:sequence>
            <xsd:element name="Default_Job_Title" type="xsd:string" minOccurs="0"/>
            <xsd:element name="Average_Pay_-_Amount" type="xsd:decimal" minOccurs="0"/>
            <xsd:element name="job_profile_id" type="xsd:string" minOccurs="0"/>
            <xsd:element name="Languages" type="xsd:string" minOccurs="0"/>
            <xsd:element name="Default_Assessment_Tests" type="xsd:string" minOccurs="0"/>
            <xsd:element name="Business_Unit_or_Business_Unit_Hierarchy_Container" type="xsd:string" minOccurs="0"/>
            <xsd:element name="Candidate_Details_group" type="wd:Candidate_Details_groupType" minOccurs="0" maxOccurs="unbounded"/>
        </xsd:sequence>
    </xsd:complexType>
    <xsd:complexType name="Report_DataType">
        <xsd:sequence>
            <xsd:element name="Report_Entry" type="wd:Report_EntryType" minOccurs="0" maxOccurs="unbounded"/>
        </xsd:sequence>
    </xsd:complexType>
</xsd:schema>
"""

class DiscoveryTest(unittest.TestCase):


    def test_generate_schema_for_report(self):

        expected = {'properties':
                    {'Average_Pay_-_Amount': {'type': ['string', 'null'],
                                              'format': 'singer.decimal'},
                     'Business_Unit_or_Business_Unit_Hierarchy_Container': {'type': ['string', 'null']},
                     'Candidate_Details_group': {'items':
                                                 {'properties': {'Employee': {'type': ['string', 'null']},
                                                                 'Potential': {'type': ['string', 'null']},
                                                                 'Willing_To_Travel': {'type': ['string', 'null']}},
                                                  'type': ['null', 'object']},
                                                 'type': ['null', 'array']},
                     'Default_Assessment_Tests': {'type': ['string', 'null']},
                     'Default_Job_Title': {'type': ['string', 'null']},
                     'Languages': {'type': ['string', 'null']},
                     'job_profile_id': {'type': ['string', 'null']}},
                    'type': 'object'}

        actual = discover.generate_schema_for_report(xsd)
        self.assertEqual(expected, actual)

    def test_generate_schema_for_report_maps_richtext_to_string(self):
        """A wd:RichText field in Report_EntryType is emitted as a plain string."""
        richtext_xsd = """<?xml version="1.0" encoding="UTF-8"?>
<xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:wd="urn:com.workday.report/Stitch_Testing_2" elementFormDefault="qualified" attributeFormDefault="qualified" targetNamespace="urn:com.workday.report/Stitch_Testing_2">
    <xsd:element name="Report_Data" type="wd:Report_DataType"/>
    <xsd:simpleType name="RichText">
        <xsd:restriction base="xsd:string"/>
    </xsd:simpleType>
    <xsd:complexType name="Report_EntryType">
        <xsd:sequence>
            <xsd:element name="JOB_PROD_RESPONSIBILITIES" type="wd:RichText" minOccurs="0"/>
        </xsd:sequence>
    </xsd:complexType>
    <xsd:complexType name="Report_DataType">
        <xsd:sequence>
            <xsd:element name="Report_Entry" type="wd:Report_EntryType" minOccurs="0" maxOccurs="unbounded"/>
        </xsd:sequence>
    </xsd:complexType>
</xsd:schema>
"""
        expected = {
            "type": "object",
            "properties": {
                "JOB_PROD_RESPONSIBILITIES": {"type": ["string", "null"]},
            },
        }
        self.assertEqual(expected, discover.generate_schema_for_report(richtext_xsd))


class TestElementToSchema(unittest.TestCase):
    """Test _element_to_schema mapping of xsd types to JSON schema."""

    def _element(self, elem_type, **attrs):
        """Build an xsd:element with the given type and attributes."""
        attrib = {"name": "field", "type": elem_type}
        attrib.update(attrs)
        return ElementTree.Element("{http://www.w3.org/2001/XMLSchema}element", attrib)

    def test_decimal_returns_singer_decimal_string(self):
        result = discover._element_to_schema(self._element("xsd:decimal"))
        self.assertEqual(result, {"type": ["string"], "format": "singer.decimal"})

    def test_nullable_decimal_returns_nullable_singer_decimal_string(self):
        result = discover._element_to_schema(self._element("xsd:decimal", minOccurs="0"))
        self.assertEqual(result, {"type": ["string", "null"], "format": "singer.decimal"})

    def test_richtext_returns_string(self):
        result = discover._element_to_schema(self._element("wd:RichText"))
        self.assertEqual(result, {"type": ["string"]})

    def test_nullable_richtext_returns_nullable_string(self):
        result = discover._element_to_schema(self._element("wd:RichText", minOccurs="0"))
        self.assertEqual(result, {"type": ["string", "null"]})

    def test_repeated_decimal_returns_array_of_singer_decimal(self):
        result = discover._element_to_schema(self._element("xsd:decimal", maxOccurs="unbounded"))
        self.assertEqual(result, {
            "type": "array",
            "items": {"type": ["string"], "format": "singer.decimal"},
        })

    def test_repeated_nullable_decimal_returns_nullable_array_of_singer_decimal(self):
        result = discover._element_to_schema(
            self._element("xsd:decimal", minOccurs="0", maxOccurs="unbounded"))
        self.assertEqual(result, {
            "type": ["null", "array"],
            "items": {"type": ["string", "null"], "format": "singer.decimal"},
        })

    def test_repeated_richtext_returns_array_of_string(self):
        result = discover._element_to_schema(self._element("wd:RichText", maxOccurs="unbounded"))
        self.assertEqual(result, {
            "type": "array",
            "items": {"type": ["string"]},
        })

    def test_repeated_nullable_richtext_returns_nullable_array_of_string(self):
        result = discover._element_to_schema(
            self._element("wd:RichText", minOccurs="0", maxOccurs="unbounded"))
        self.assertEqual(result, {
            "type": ["null", "array"],
            "items": {"type": ["string", "null"]},
        })

    def test_string_returns_string(self):
        result = discover._element_to_schema(self._element("xsd:string"))
        self.assertEqual(result, {"type": ["string"]})

    def test_boolean_returns_boolean(self):
        result = discover._element_to_schema(self._element("xsd:boolean"))
        self.assertEqual(result, {"type": ["boolean"]})

    def test_undefined_datatype_defaults_to_string(self):
        result = discover._element_to_schema(self._element("wd:UnknownType", minOccurs="0"))
        self.assertEqual(result, {"type": ["string", "null"]})

    def test_xsd_numeric_primitives(self):
        self.assertEqual(discover._element_to_schema(self._element("xsd:int")), {"type": ["integer"]})
        self.assertEqual(discover._element_to_schema(self._element("xsd:double")), {"type": ["number"]})

    def test_other_xsd_primitives_default_to_string(self):
        self.assertEqual(discover._element_to_schema(self._element("xsd:anyURI")), {"type": ["string"]})

    def test_max_occurs_one_is_scalar(self):
        self.assertEqual(discover._element_to_schema(self._element("xsd:string", maxOccurs="1")),
                         {"type": ["string"]})


reference_xsd = """<?xml version="1.0" encoding="UTF-8"?>
<xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:wd="urn:com.workday.report/Test" elementFormDefault="qualified" attributeFormDefault="qualified" targetNamespace="urn:com.workday.report/Test">
    <xsd:element name="Report_Data" type="wd:Report_DataType"/>
    <xsd:element name="Execute_Report" type="wd:Execute_ReportType"/>
    <xsd:simpleType name="Report_TypeReferenceEnumeration">
        <xsd:restriction base="xsd:string"/>
    </xsd:simpleType>
    <xsd:complexType name="Report_ParametersType"><xsd:sequence/></xsd:complexType>
    <xsd:complexType name="Execute_ReportType">
        <xsd:sequence>
            <xsd:element name="Report_Parameters" type="wd:Report_ParametersType" minOccurs="0"/>
            <xsd:element name="Authentication" type="wd:AuthenticationType" minOccurs="0"/>
        </xsd:sequence>
    </xsd:complexType>
    <xsd:complexType name="AuthenticationType">
        <xsd:sequence>
            <xsd:element name="Proxy_User_Name" type="xsd:string" minOccurs="0" maxOccurs="1"/>
        </xsd:sequence>
    </xsd:complexType>
    <xsd:complexType name="Instance_IDType">
        <xsd:simpleContent>
            <xsd:extension base="xsd:string">
                <xsd:attribute name="type" type="xsd:string"/>
            </xsd:extension>
        </xsd:simpleContent>
    </xsd:complexType>
    <xsd:complexType name="InstanceObjectType">
        <xsd:sequence>
            <xsd:element name="ID" type="wd:Instance_IDType" minOccurs="0" maxOccurs="unbounded"/>
        </xsd:sequence>
        <xsd:attribute name="Descriptor" type="xsd:string"/>
    </xsd:complexType>
    <xsd:complexType name="Report_TypeObjectIDType">
        <xsd:simpleContent>
            <xsd:extension base="xsd:string">
                <xsd:attribute name="type" type="wd:Report_TypeReferenceEnumeration" use="required"/>
            </xsd:extension>
        </xsd:simpleContent>
    </xsd:complexType>
    <xsd:complexType name="MoneyType">
        <xsd:simpleContent>
            <xsd:extension base="xsd:decimal">
                <xsd:attribute name="Currency_Code" type="xsd:string"/>
            </xsd:extension>
        </xsd:simpleContent>
    </xsd:complexType>
    <xsd:complexType name="FieldsType">
        <xsd:sequence>
            <xsd:element name="FieldsWID" type="xsd:string" minOccurs="0"/>
            <xsd:element name="Category" type="wd:InstanceObjectType" minOccurs="0"/>
        </xsd:sequence>
    </xsd:complexType>
    <xsd:complexType name="Report_EntryType">
        <xsd:sequence>
            <xsd:element name="Related_Action_Menu_Category" type="wd:InstanceObjectType" minOccurs="0"/>
            <xsd:element name="Report_Tags" type="wd:InstanceObjectType" minOccurs="0" maxOccurs="unbounded"/>
            <xsd:element name="Type_ID" type="wd:Report_TypeObjectIDType" minOccurs="0"/>
            <xsd:element name="Amount" type="wd:MoneyType" minOccurs="0"/>
            <xsd:element name="Fields" type="wd:FieldsType" minOccurs="0" maxOccurs="unbounded"/>
        </xsd:sequence>
    </xsd:complexType>
    <xsd:complexType name="Report_DataType">
        <xsd:sequence>
            <xsd:element name="Report_Entry" type="wd:Report_EntryType" minOccurs="0" maxOccurs="unbounded"/>
        </xsd:sequence>
    </xsd:complexType>
</xsd:schema>
"""


class TestGenerateSchemaWorkdayTypes(unittest.TestCase):
    """Workday-defined reference, ID and simpleContent types are resolved generically."""

    def test_reference_id_and_simple_content_types(self):
        expected = {
            "type": "object",
            "properties": {
                "Related_Action_Menu_Category": {"type": ["string", "null"]},
                "Report_Tags": {"type": ["null", "array"], "items": {"type": ["string", "null"]}},
                "Type_ID": {"type": ["string", "null"]},
                "Amount": {"type": ["string", "null"], "format": "singer.decimal"},
                "Fields": {
                    "type": ["null", "array"],
                    "items": {
                        "type": ["null", "object"],
                        "properties": {
                            "FieldsWID": {"type": ["string", "null"]},
                            "Category": {"type": ["string", "null"]},
                        },
                    },
                },
            },
        }
        self.assertEqual(expected, discover.generate_schema_for_report(reference_xsd))


def _schema_for_entry(type_definitions, entry_elements):
    """Build a minimal report XSD around the given type definitions and Report_EntryType elements."""
    report_xsd = """<?xml version="1.0" encoding="UTF-8"?>
<xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:wd="urn:com.workday.report/Test" targetNamespace="urn:com.workday.report/Test">
    {types}
    <xsd:complexType name="Report_EntryType">
        <xsd:sequence>{elements}</xsd:sequence>
    </xsd:complexType>
    <xsd:complexType name="Report_DataType">
        <xsd:sequence>
            <xsd:element name="Report_Entry" type="wd:Report_EntryType" minOccurs="0" maxOccurs="unbounded"/>
        </xsd:sequence>
    </xsd:complexType>
</xsd:schema>""".format(types=type_definitions, elements=entry_elements)
    return discover.generate_schema_for_report(report_xsd)["properties"]


class TestSimpleTypeResolution(unittest.TestCase):
    """Named xsd:simpleType definitions resolve to the schema of their restriction base."""

    def test_string_restriction_resolves_to_string(self):
        props = _schema_for_entry(
            '<xsd:simpleType name="RichText"><xsd:restriction base="xsd:string"/></xsd:simpleType>',
            '<xsd:element name="Notes" type="wd:RichText" minOccurs="0"/>')
        self.assertEqual(props["Notes"], {"type": ["string", "null"]})

    def test_enumeration_resolves_to_string(self):
        props = _schema_for_entry(
            '<xsd:simpleType name="Status_Enumeration"><xsd:restriction base="xsd:string">'
            '<xsd:enumeration value="Active"/><xsd:enumeration value="Inactive"/>'
            '</xsd:restriction></xsd:simpleType>',
            '<xsd:element name="Status" type="wd:Status_Enumeration"/>')
        self.assertEqual(props["Status"], {"type": ["string"]})

    def test_decimal_restriction_resolves_to_singer_decimal(self):
        props = _schema_for_entry(
            '<xsd:simpleType name="Rate"><xsd:restriction base="xsd:decimal"/></xsd:simpleType>',
            '<xsd:element name="Rate" type="wd:Rate" minOccurs="0"/>')
        self.assertEqual(props["Rate"], {"type": ["string", "null"], "format": "singer.decimal"})

    def test_chained_simple_types_resolve_to_final_base(self):
        props = _schema_for_entry(
            '<xsd:simpleType name="Base_Date"><xsd:restriction base="xsd:date"/></xsd:simpleType>'
            '<xsd:simpleType name="Hire_Date"><xsd:restriction base="wd:Base_Date"/></xsd:simpleType>',
            '<xsd:element name="Hire_Date" type="wd:Hire_Date" minOccurs="0"/>')
        self.assertEqual(props["Hire_Date"], {"type": ["string", "null"], "format": "date-time"})

    def test_list_simple_type_resolves_to_string(self):
        props = _schema_for_entry(
            '<xsd:simpleType name="Codes"><xsd:list itemType="xsd:string"/></xsd:simpleType>',
            '<xsd:element name="Codes" type="wd:Codes"/>')
        self.assertEqual(props["Codes"], {"type": ["string"]})

    def test_inline_simple_type(self):
        props = _schema_for_entry(
            '',
            '<xsd:element name="Flag"><xsd:simpleType>'
            '<xsd:restriction base="xsd:boolean"/></xsd:simpleType></xsd:element>')
        self.assertEqual(props["Flag"], {"type": ["boolean"]})


class TestComplexTypeResolution(unittest.TestCase):
    """Named xsd:complexType definitions resolve to scalar, reference or nested-object schemas."""

    def test_simple_content_id_type_resolves_to_base_string(self):
        props = _schema_for_entry(
            '<xsd:complexType name="Instance_IDType"><xsd:simpleContent>'
            '<xsd:extension base="xsd:string"><xsd:attribute name="type" type="xsd:string"/></xsd:extension>'
            '</xsd:simpleContent></xsd:complexType>',
            '<xsd:element name="ID" type="wd:Instance_IDType" minOccurs="0"/>')
        self.assertEqual(props["ID"], {"type": ["string", "null"]})

    def test_simple_content_money_type_resolves_to_decimal(self):
        props = _schema_for_entry(
            '<xsd:complexType name="MoneyType"><xsd:simpleContent>'
            '<xsd:extension base="xsd:decimal"><xsd:attribute name="Currency_Code" type="xsd:string"/></xsd:extension>'
            '</xsd:simpleContent></xsd:complexType>',
            '<xsd:element name="Salary" type="wd:MoneyType" minOccurs="0"/>')
        self.assertEqual(props["Salary"], {"type": ["string", "null"], "format": "singer.decimal"})

    def test_simple_content_based_on_named_simple_type(self):
        props = _schema_for_entry(
            '<xsd:simpleType name="Code_Enumeration"><xsd:restriction base="xsd:string"/></xsd:simpleType>'
            '<xsd:complexType name="Code_IDType"><xsd:simpleContent>'
            '<xsd:extension base="wd:Code_Enumeration"/></xsd:simpleContent></xsd:complexType>',
            '<xsd:element name="Code" type="wd:Code_IDType"/>')
        self.assertEqual(props["Code"], {"type": ["string"]})

    def test_reference_object_type_resolves_to_string(self):
        props = _schema_for_entry(
            '<xsd:complexType name="Instance_IDType"><xsd:simpleContent>'
            '<xsd:extension base="xsd:string"/></xsd:simpleContent></xsd:complexType>'
            '<xsd:complexType name="InstanceObjectType"><xsd:sequence>'
            '<xsd:element name="ID" type="wd:Instance_IDType" minOccurs="0" maxOccurs="unbounded"/>'
            '</xsd:sequence><xsd:attribute name="Descriptor" type="xsd:string"/></xsd:complexType>',
            '<xsd:element name="Owner" type="wd:InstanceObjectType" minOccurs="0"/>'
            '<xsd:element name="Tags" type="wd:InstanceObjectType" minOccurs="0" maxOccurs="unbounded"/>')
        self.assertEqual(props["Owner"], {"type": ["string", "null"]})
        self.assertEqual(props["Tags"], {"type": ["null", "array"], "items": {"type": ["string", "null"]}})

    def test_group_type_resolves_to_nested_object(self):
        props = _schema_for_entry(
            '<xsd:complexType name="FieldsType"><xsd:sequence>'
            '<xsd:element name="FieldName" type="xsd:string" minOccurs="0"/>'
            '<xsd:element name="Is_Active" type="xsd:boolean" minOccurs="0"/>'
            '<xsd:element name="Created" type="xsd:dateTime" minOccurs="0"/>'
            '</xsd:sequence></xsd:complexType>',
            '<xsd:element name="Fields" type="wd:FieldsType" minOccurs="0" maxOccurs="unbounded"/>')
        self.assertEqual(props["Fields"], {
            "type": ["null", "array"],
            "items": {
                "type": ["null", "object"],
                "properties": {
                    "FieldName": {"type": ["string", "null"]},
                    "Is_Active": {"type": ["boolean", "null"]},
                    "Created": {"type": ["string", "null"], "format": "date-time"},
                },
            },
        })

    def test_nested_group_containing_reference_and_group(self):
        props = _schema_for_entry(
            '<xsd:complexType name="Business_ObjectObjectType"><xsd:sequence/>'
            '<xsd:attribute name="Descriptor" type="xsd:string"/></xsd:complexType>'
            '<xsd:complexType name="InnerType"><xsd:sequence>'
            '<xsd:element name="Code" type="xsd:string" minOccurs="0"/>'
            '</xsd:sequence></xsd:complexType>'
            '<xsd:complexType name="OuterType"><xsd:sequence>'
            '<xsd:element name="BusinessObject" type="wd:Business_ObjectObjectType" minOccurs="0"/>'
            '<xsd:element name="Inner" type="wd:InnerType" minOccurs="0"/>'
            '</xsd:sequence></xsd:complexType>',
            '<xsd:element name="Outer" type="wd:OuterType" minOccurs="0"/>')
        self.assertEqual(props["Outer"], {
            "type": ["null", "object"],
            "properties": {
                "BusinessObject": {"type": ["string", "null"]},
                "Inner": {"type": ["null", "object"], "properties": {"Code": {"type": ["string", "null"]}}},
            },
        })

    def test_inline_complex_type(self):
        props = _schema_for_entry(
            '',
            '<xsd:element name="Address" minOccurs="0"><xsd:complexType><xsd:sequence>'
            '<xsd:element name="City" type="xsd:string" minOccurs="0"/>'
            '</xsd:sequence></xsd:complexType></xsd:element>')
        self.assertEqual(props["Address"], {
            "type": ["null", "object"],
            "properties": {"City": {"type": ["string", "null"]}},
        })

    def test_recursive_complex_type_falls_back_to_string(self):
        props = _schema_for_entry(
            '<xsd:complexType name="NodeType"><xsd:sequence>'
            '<xsd:element name="Name" type="xsd:string" minOccurs="0"/>'
            '<xsd:element name="Child" type="wd:NodeType" minOccurs="0"/>'
            '</xsd:sequence></xsd:complexType>',
            '<xsd:element name="Node" type="wd:NodeType" minOccurs="0"/>')
        self.assertEqual(props["Node"], {
            "type": ["null", "object"],
            "properties": {
                "Name": {"type": ["string", "null"]},
                "Child": {"type": ["string", "null"]},
            },
        })

    def test_inline_complex_type_children_do_not_leak_to_parent(self):
        props = _schema_for_entry(
            '<xsd:complexType name="WorkerType"><xsd:sequence>'
            '<xsd:element name="Name" type="xsd:string" minOccurs="0"/>'
            '<xsd:element name="Address" minOccurs="0"><xsd:complexType><xsd:sequence>'
            '<xsd:element name="City" type="xsd:string" minOccurs="0"/>'
            '</xsd:sequence></xsd:complexType></xsd:element>'
            '</xsd:sequence></xsd:complexType>',
            '<xsd:element name="Worker" type="wd:WorkerType" minOccurs="0"/>')
        self.assertEqual(props["Worker"], {
            "type": ["null", "object"],
            "properties": {
                "Name": {"type": ["string", "null"]},
                "Address": {"type": ["null", "object"], "properties": {"City": {"type": ["string", "null"]}}},
            },
        })

    def test_choice_and_nested_sequence_elements_are_included(self):
        props = _schema_for_entry(
            '<xsd:complexType name="ContactType"><xsd:sequence>'
            '<xsd:choice><xsd:element name="Email" type="xsd:string"/>'
            '<xsd:element name="Phone" type="xsd:string"/></xsd:choice>'
            '<xsd:sequence><xsd:element name="Primary" type="xsd:boolean"/></xsd:sequence>'
            '</xsd:sequence></xsd:complexType>',
            '<xsd:element name="Contact" type="wd:ContactType"/>')
        self.assertEqual(set(props["Contact"]["properties"]), {"Email", "Phone", "Primary"})

    def test_extension_inherits_base_type_fields(self):
        props = _schema_for_entry(
            '<xsd:complexType name="PersonType"><xsd:sequence>'
            '<xsd:element name="Name" type="xsd:string" minOccurs="0"/>'
            '<xsd:element name="Birth_Date" type="xsd:date" minOccurs="0"/>'
            '</xsd:sequence></xsd:complexType>'
            '<xsd:complexType name="EmployeeType"><xsd:complexContent>'
            '<xsd:extension base="wd:PersonType"><xsd:sequence>'
            '<xsd:element name="Employee_ID" type="xsd:string" minOccurs="0"/>'
            '</xsd:sequence></xsd:extension>'
            '</xsd:complexContent></xsd:complexType>',
            '<xsd:element name="Employee" type="wd:EmployeeType" minOccurs="0"/>')
        self.assertEqual(props["Employee"], {
            "type": ["null", "object"],
            "properties": {
                "Name": {"type": ["string", "null"]},
                "Birth_Date": {"type": ["string", "null"], "format": "date-time"},
                "Employee_ID": {"type": ["string", "null"]},
            },
        })

    def test_multi_level_extension_inherits_all_ancestor_fields(self):
        props = _schema_for_entry(
            '<xsd:complexType name="BaseType"><xsd:sequence>'
            '<xsd:element name="A" type="xsd:string"/></xsd:sequence></xsd:complexType>'
            '<xsd:complexType name="MiddleType"><xsd:complexContent><xsd:extension base="wd:BaseType">'
            '<xsd:sequence><xsd:element name="B" type="xsd:string"/></xsd:sequence>'
            '</xsd:extension></xsd:complexContent></xsd:complexType>'
            '<xsd:complexType name="LeafType"><xsd:complexContent><xsd:extension base="wd:MiddleType">'
            '<xsd:sequence><xsd:element name="C" type="xsd:string"/></xsd:sequence>'
            '</xsd:extension></xsd:complexContent></xsd:complexType>',
            '<xsd:element name="Leaf" type="wd:LeafType"/>')
        self.assertEqual(list(props["Leaf"]["properties"]), ["A", "B", "C"])

    def test_report_entry_type_extension_inherits_base_columns(self):
        report_xsd = """<?xml version="1.0" encoding="UTF-8"?>
<xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema" xmlns:wd="urn:com.workday.report/Test" targetNamespace="urn:com.workday.report/Test">
    <xsd:complexType name="Base_EntryType"><xsd:sequence>
        <xsd:element name="Inherited" type="xsd:string" minOccurs="0"/>
    </xsd:sequence></xsd:complexType>
    <xsd:complexType name="Report_EntryType"><xsd:complexContent>
        <xsd:extension base="wd:Base_EntryType"><xsd:sequence>
            <xsd:element name="Own" type="xsd:string" minOccurs="0"/>
        </xsd:sequence></xsd:extension>
    </xsd:complexContent></xsd:complexType>
</xsd:schema>"""
        props = discover.generate_schema_for_report(report_xsd)["properties"]
        self.assertEqual(props, {
            "Inherited": {"type": ["string", "null"]},
            "Own": {"type": ["string", "null"]},
        })

    def test_unrelated_complex_types_are_ignored(self):
        props = _schema_for_entry(
            '<xsd:complexType name="Execute_ReportType"><xsd:sequence>'
            '<xsd:element name="Authentication" type="wd:UndefinedType" minOccurs="0"/>'
            '</xsd:sequence></xsd:complexType>',
            '<xsd:element name="Name" type="xsd:string"/>')
        self.assertEqual(props, {"Name": {"type": ["string"]}})

    def test_customer_xsd_generates_schema(self):
        """The Pima County WD_Custom_Reports XSD that previously failed on Instance_IDType."""
        import os
        path = os.path.join(os.path.dirname(__file__), "..", "..", "Qlik_Extract_-_WD_Custom_Reports_XSD.xml")
        if not os.path.exists(path):
            self.skipTest("customer XSD fixture not present")
        with open(path, encoding="utf-8") as f:
            props = discover.generate_schema_for_report(f.read())["properties"]
        self.assertEqual(props["Related_Action_Menu_Category"], {"type": ["string", "null"]})
        self.assertEqual(props["ReportOwner"], {"type": ["string", "null"]})
        self.assertEqual(props["BusinessObject"], {
            "type": ["null", "object"],
            "properties": {"BusinessObject": {"type": ["string", "null"]}},
        })
        self.assertEqual(props["CreatedOn"], {"type": ["string", "null"], "format": "date-time"})
        self.assertEqual(props["Shared"], {"type": ["boolean", "null"]})


class TestXsdNamespacePrefix(unittest.TestCase):
    """Built-in types are recognised by the XSD namespace URI, not a hardcoded prefix."""

    def test_custom_prefix_bound_to_xsd_namespace(self):
        custom_prefix_xsd = """<?xml version="1.0" encoding="UTF-8"?>
<s:schema xmlns:s="http://www.w3.org/2001/XMLSchema" xmlns:wd="urn:com.workday.report/Test" targetNamespace="urn:com.workday.report/Test">
    <s:complexType name="Report_EntryType">
        <s:sequence>
            <s:element name="Active" type="s:boolean" minOccurs="0"/>
            <s:element name="Count" type="s:int"/>
            <s:element name="Hired" type="s:date"/>
        </s:sequence>
    </s:complexType>
</s:schema>"""
        props = discover.generate_schema_for_report(custom_prefix_xsd)["properties"]
        self.assertEqual(props, {
            "Active": {"type": ["boolean", "null"]},
            "Count": {"type": ["integer"]},
            "Hired": {"type": ["string"], "format": "date-time"},
        })

    def test_xsd_prefix_bound_to_other_namespace_is_not_builtin(self):
        other_ns_xsd = """<?xml version="1.0" encoding="UTF-8"?>
<x:schema xmlns:x="http://www.w3.org/2001/XMLSchema" xmlns:xsd="urn:not-xsd" targetNamespace="urn:not-xsd">
    <x:simpleType name="boolean"><x:restriction base="x:string"/></x:simpleType>
    <x:complexType name="Report_EntryType">
        <x:sequence><x:element name="Flag" type="xsd:boolean"/></x:sequence>
    </x:complexType>
</x:schema>"""
        props = discover.generate_schema_for_report(other_ns_xsd)["properties"]
        self.assertEqual(props, {"Flag": {"type": ["string"]}})


class TestInferSchemaFromValue(unittest.TestCase):
    """Test infer_schema_from_value type inference for various Python values."""

    def test_none_returns_nullable_string(self):
        result = discover.infer_schema_from_value(None)
        self.assertEqual(result, {"type": ["string", "null"]})

    def test_string_returns_nullable_string(self):
        result = discover.infer_schema_from_value("hello")
        self.assertEqual(result, {"type": ["string", "null"]})

    def test_bool_returns_nullable_boolean(self):
        result = discover.infer_schema_from_value(True)
        self.assertEqual(result, {"type": ["boolean", "null"]})

    def test_int_returns_nullable_number(self):
        result = discover.infer_schema_from_value(42)
        self.assertEqual(result, {"type": ["number", "null"]})

    def test_float_returns_nullable_number(self):
        result = discover.infer_schema_from_value(3.14)
        self.assertEqual(result, {"type": ["number", "null"]})

    def test_dict_returns_object_with_properties(self):
        result = discover.infer_schema_from_value({"name": "Alice", "age": 30})
        self.assertEqual(result, {
            "type": "object",
            "properties": {
                "name": {"type": ["string", "null"]},
                "age": {"type": ["number", "null"]},
            }
        })

    def test_list_returns_array_with_item_type(self):
        result = discover.infer_schema_from_value(["a", "b"])
        self.assertEqual(result, {
            "type": "array",
            "items": {"type": ["string", "null"]}
        })

    def test_empty_list_returns_array_with_nullable_string_items(self):
        result = discover.infer_schema_from_value([])
        self.assertEqual(result, {
            "type": "array",
            "items": {"type": ["string", "null"]}
        })


class TestEnrichSchemaFromData(unittest.TestCase):
    """Test enrich_schema_from_data merging of data-discovered columns into schema."""

    def _base_schema(self):
        """Return a minimal schema with two known columns."""
        return {
            "type": "object",
            "properties": {
                "col_a": {"type": ["string", "null"]},
                "col_b": {"type": ["number", "null"]},
            }
        }

    @patch("tap_workday_raas.discover.stream_report")
    def test_adds_columns_found_in_data_but_not_in_xsd(self, mock_stream):
        """Columns present in JSON records but missing from XSD are added to schema."""
        mock_stream.return_value = iter([
            {"col_a": "v1", "col_b": 1, "col_c": "extra", "col_d": 99},
        ])
        schema = self._base_schema()
        result = discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client())

        self.assertIn("col_c", result["properties"])
        self.assertEqual(result["properties"]["col_c"], {"type": ["string", "null"]})
        self.assertIn("col_d", result["properties"])
        self.assertEqual(result["properties"]["col_d"], {"type": ["number", "null"]})

    @patch("tap_workday_raas.discover.stream_report")
    def test_does_not_overwrite_existing_xsd_columns(self, mock_stream):
        """Columns already in the XSD schema retain their original type definition."""
        mock_stream.return_value = iter([
            {"col_a": 12345, "col_b": "string_value"},
        ])
        schema = self._base_schema()
        result = discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client())

        # Original types should be preserved, not overwritten by inferred types
        self.assertEqual(result["properties"]["col_a"], {"type": ["string", "null"]})
        self.assertEqual(result["properties"]["col_b"], {"type": ["number", "null"]})

    @patch("tap_workday_raas.discover.stream_report")
    def test_no_extra_columns_leaves_schema_unchanged(self, mock_stream):
        """When data has exactly the same columns as XSD, schema is unchanged."""
        mock_stream.return_value = iter([
            {"col_a": "v1", "col_b": 42},
        ])
        schema = self._base_schema()
        original_props = dict(schema["properties"])
        result = discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client())

        self.assertEqual(result["properties"], original_props)

    @patch("tap_workday_raas.discover.stream_report")
    def test_handles_stream_report_error_gracefully(self, mock_stream):
        """If stream_report raises an exception, the original schema is returned."""
        mock_stream.side_effect = Exception("connection refused")
        schema = self._base_schema()
        original_props = dict(schema["properties"])
        result = discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client())

        self.assertEqual(result["properties"], original_props)

    @patch("tap_workday_raas.discover.stream_report")
    def test_handles_empty_data(self, mock_stream):
        """If the report returns zero records, schema is unchanged."""
        mock_stream.return_value = iter([])
        schema = self._base_schema()
        original_props = dict(schema["properties"])
        result = discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client())

        self.assertEqual(result["properties"], original_props)

    @patch("tap_workday_raas.discover.stream_report")
    def test_collects_columns_across_multiple_records(self, mock_stream):
        """Columns that appear in different records are all captured."""
        mock_stream.return_value = iter([
            {"col_a": "v1"},
            {"col_a": "v2", "col_c": "extra1"},
            {"col_a": "v3", "col_d": 100},
        ])
        schema = self._base_schema()
        result = discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client())

        self.assertIn("col_c", result["properties"])
        self.assertIn("col_d", result["properties"])

    @patch("tap_workday_raas.discover.stream_report")
    def test_prefers_non_none_value_for_type_inference(self, mock_stream):
        """When a column is None in early records, a later non-None value is used for inference."""
        mock_stream.return_value = iter([
            {"col_a": "v1", "col_new": None},
            {"col_a": "v2", "col_new": 42},
        ])
        schema = self._base_schema()
        result = discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client())

        self.assertIn("col_new", result["properties"])
        self.assertEqual(result["properties"]["col_new"], {"type": ["number", "null"]})

    @patch("tap_workday_raas.discover.stream_report")
    def test_sample_size_limits_records_read(self, mock_stream):
        """Only sample_size records should be consumed from the stream."""
        consumed = []
        def counting_iter():
            for i in range(200):
                consumed.append(i)
                yield {"col_a": f"v{i}"}

        mock_stream.return_value = counting_iter()
        schema = self._base_schema()

        discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client(), sample_size=5)

        self.assertEqual(len(consumed), 5, "Should consume exactly sample_size records")

    @patch("tap_workday_raas.discover.stream_report")
    def test_sample_size_zero_skips_data_fetch(self, mock_stream):
        """When sample_size is 0, no records should be fetched and schema is unchanged."""
        schema = self._base_schema()
        original_props = dict(schema["properties"])
        result = discover.enrich_schema_from_data(schema, "http://fake", _make_auth_client(), sample_size=0)

        mock_stream.assert_not_called()
        self.assertEqual(result["properties"], original_props)


class TestDiscoverStreamsEnrichment(unittest.TestCase):
    """Test discover_streams always enriches schema from data."""

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_enrich_schema_always_called(self, mock_xsd, mock_enrich):
        """enrich_schema_from_data is always called during discovery."""
        mock_xsd.return_value = xsd
        mock_enrich.side_effect = lambda schema, *a, **kw: schema

        config = {
            "tenant": "test-tenant",
            "hostname": "test.workday.com",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token",
            "reports": '[{"report_url": "http://fake", "report_name": "test_report"}]',
        }
        discover.discover_streams(config, _make_auth_client())
        mock_enrich.assert_called_once()


def _make_http_error(status_code, response_text="Server Error"):
    """Helper to construct a requests.exceptions.HTTPError with a mock response."""
    mock_response = MagicMock()
    mock_response.status_code = status_code
    mock_response.text = response_text
    error = requests.exceptions.HTTPError(response=mock_response)
    return error


class TestDiscoverStreamsDuplicateReportNames(unittest.TestCase):
    """Test that duplicate report names are rejected during discovery."""

    def _config(self, reports):
        import json
        return {
            "tenant": "test-tenant",
            "hostname": "test.workday.com",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token",
            "reports": json.dumps(reports),
        }

    def test_duplicate_report_names_raises_value_error(self):
        """discover_streams raises ValueError when two reports share the same name."""
        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "my_report"},
            {"report_url": "http://fake/r2", "report_name": "my_report"},
        ])
        with self.assertRaises(ValueError) as ctx:
            discover.discover_streams(config, _make_auth_client())

        self.assertIn("my_report", str(ctx.exception))

    def test_multiple_duplicate_report_names_all_listed(self):
        """All duplicate names are included in the error message."""
        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_a"},
            {"report_url": "http://fake/r2", "report_name": "report_b"},
            {"report_url": "http://fake/r3", "report_name": "report_a"},
            {"report_url": "http://fake/r4", "report_name": "report_b"},
        ])
        with self.assertRaises(ValueError) as ctx:
            discover.discover_streams(config, _make_auth_client())

        error_msg = str(ctx.exception)
        self.assertIn("report_a", error_msg)
        self.assertIn("report_b", error_msg)

    def test_unique_report_names_does_not_raise(self):
        """No error is raised when all report names are unique."""
        from unittest.mock import patch
        with patch("tap_workday_raas.discover.download_xsd") as mock_xsd, \
             patch("tap_workday_raas.discover.enrich_schema_from_data") as mock_enrich:
            import xml.etree.ElementTree as ET
            mock_xsd.return_value = xsd
            mock_enrich.side_effect = lambda schema, *a, **kw: schema

            config = self._config([
                {"report_url": "http://fake/r1", "report_name": "report_x"},
                {"report_url": "http://fake/r2", "report_name": "report_y"},
            ])
            # Should not raise
            streams = discover.discover_streams(config, _make_auth_client())
            stream_names = [s["tap_stream_id"] for s in streams]
            self.assertIn("report_x", stream_names)
            self.assertIn("report_y", stream_names)


class TestDiscoverStreamsErrorHandling(unittest.TestCase):
    """Test per-report error handling in discover_streams."""

    def _config(self, reports):
        import json
        return {
            "tenant": "test-tenant",
            "hostname": "test.workday.com",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token",
            "reports": json.dumps(reports),
        }

    def test_http_error_logs_only_sanitized_diagnostic_headers(self):
        config = self._config([{"report_url": "http://fake/r1", "report_name": "report_1"}])
        for failing_step in ("download_xsd", "enrich_schema_from_data"):
            with self.subTest(failing_step=failing_step):
                response = requests.Response()
                response.status_code = 406
                response._content = b""
                response.headers.update({
                    "X-Request-ID": "request-123\r\nnext",
                    "X-Correlation-ID": "x" * 300,
                    "Retry-After": "30",
                    "WD-Stat-Request-ID": "wd-456",
                    "X-WD-GID": "GID|789",
                    "Set-Cookie": "secret-cookie",
                    "Authorization": "secret-authorization",
                })
                with patch("tap_workday_raas.discover.download_xsd", return_value=xsd) as mock_xsd, \
                     patch("tap_workday_raas.discover.enrich_schema_from_data") as mock_enrich, \
                     patch("tap_workday_raas.discover.LOGGER.error") as mock_log:
                    failing_mock = mock_xsd if failing_step == "download_xsd" else mock_enrich
                    failing_mock.side_effect = requests.exceptions.HTTPError(response=response)
                    with self.assertRaises(Exception) as ctx:
                        discover.discover_streams(config, _make_auth_client())

                message, *args = mock_log.call_args.args
                logged = message % tuple(args)
                self.assertIn("406", logged)
                self.assertIn("'x-request-id': 'request-123  next'", logged)
                self.assertIn("'retry-after': '30'", logged)
                self.assertIn("'wd-stat-request-id': 'wd-456'", logged)
                self.assertIn("'x-wd-gid': 'GID|789'", logged)
                self.assertEqual(mock_log.call_args.args[-1]["x-correlation-id"], "x" * 256 + "... [truncated]")
                self.assertNotIn("secret-cookie", logged)
                self.assertNotIn("secret-authorization", logged)
                self.assertNotIn("request-123\r\n", logged)
                self.assertIn("406", str(ctx.exception))

    def test_http_error_without_response_logs_empty_headers(self):
        config = self._config([{"report_url": "http://fake/r1", "report_name": "report_1"}])
        with patch("tap_workday_raas.discover.download_xsd",
                   side_effect=requests.exceptions.HTTPError()), \
             patch("tap_workday_raas.discover.LOGGER.error") as mock_log:
            with self.assertRaises(Exception) as ctx:
                discover.discover_streams(config, _make_auth_client())
        self.assertEqual(mock_log.call_args.args[-1], {})
        self.assertIn("(response time: unknown)", str(ctx.exception))

    def test_http_error_uses_requested_url_and_elapsed_time(self):
        config = self._config([
            {
                "report_url": "http://fake/report?format=csv",
                "report_name": "report_1",
            }
        ])

        response = requests.Response()
        response.status_code = 406
        response._content = b""
        response.url = "http://fake/report?format=json"
        response.elapsed = timedelta(minutes=14, seconds=52)

        with patch("tap_workday_raas.discover.download_xsd", return_value=xsd), \
             patch(
                 "tap_workday_raas.discover.enrich_schema_from_data",
                 side_effect=requests.exceptions.HTTPError(response=response),
             ), \
             patch("tap_workday_raas.discover.LOGGER.error") as mock_log:
            with self.assertRaises(Exception) as ctx:
                discover.discover_streams(config, _make_auth_client())

        logged_message = mock_log.call_args.args[0] % tuple(mock_log.call_args.args[1:])
        self.assertIn("configured url: http://fake/report?format=csv", logged_message)
        self.assertIn("requested url: http://fake/report?format=json", logged_message)
        self.assertIn("Time to response: 892.000 s", logged_message)

        error_msg = str(ctx.exception)
        self.assertIn("http://fake/report?format=json", error_msg)
        self.assertIn("response time: 892.000 s", error_msg)

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_all_reports_succeed_returns_streams(self, mock_xsd, mock_enrich):
        """When all reports succeed, discover_streams returns all streams without raising."""
        mock_xsd.return_value = xsd
        mock_enrich.side_effect = lambda schema, *a, **kw: schema

        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_1"},
            {"report_url": "http://fake/r2", "report_name": "report_2"},
        ])
        streams = discover.discover_streams(config, _make_auth_client())

        self.assertEqual(len(streams), 2)
        stream_ids = [s["tap_stream_id"] for s in streams]
        self.assertIn("report_1", stream_ids)
        self.assertIn("report_2", stream_ids)

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_single_http_error_raises_with_status_code(self, mock_xsd, mock_enrich):
        """An HTTP error on download_xsd raises an exception containing the status code."""
        mock_xsd.side_effect = _make_http_error(500, "Internal Server Error")

        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_1"},
        ])
        with self.assertRaises(Exception) as ctx:
            discover.discover_streams(config, _make_auth_client())

        self.assertIn("500", str(ctx.exception))

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_http_error_message_contains_report_name_and_url(self, mock_xsd, mock_enrich):
        """The raised exception message includes the report name and URL."""
        mock_xsd.side_effect = _make_http_error(403, "Forbidden")

        config = self._config([
            {"report_url": "http://fake/secret_report", "report_name": "secret_report"},
        ])
        with self.assertRaises(Exception) as ctx:
            discover.discover_streams(config, _make_auth_client())

        error_msg = str(ctx.exception)
        self.assertIn("secret_report", error_msg)
        self.assertIn("http://fake/secret_report", error_msg)

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_http_error_message_contains_server_response_text(self, mock_xsd, mock_enrich):
        """The raised exception includes the server's response body text."""
        mock_xsd.side_effect = _make_http_error(500, "The report does not exist.")

        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_1"},
        ])
        with self.assertRaises(Exception) as ctx:
            discover.discover_streams(config, _make_auth_client())

        self.assertIn("The report does not exist.", str(ctx.exception))

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_one_failing_report_does_not_prevent_others(self, mock_xsd, mock_enrich):
        """A failing report is skipped and remaining reports are still discovered."""
        mock_xsd.side_effect = [
            _make_http_error(500, "Error"),   # report_1 fails
            xsd,                               # report_2 succeeds
        ]
        mock_enrich.side_effect = lambda schema, *a, **kw: schema

        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_1"},
            {"report_url": "http://fake/r2", "report_name": "report_2"},
        ])
        with self.assertRaises(Exception) as ctx:
            discover.discover_streams(config, _make_auth_client())

        # The exception should only mention the failed report
        error_msg = str(ctx.exception)
        self.assertIn("report_1", error_msg)
        self.assertNotIn("report_2", error_msg)

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_one_failing_report_still_discovers_others(self, mock_xsd, mock_enrich):
        """Streams from successful reports are still discoverable even when another fails."""
        mock_xsd.side_effect = [
            xsd,                               # report_1 succeeds
            _make_http_error(404, "Not Found"), # report_2 fails
        ]
        mock_enrich.side_effect = lambda schema, *a, **kw: schema

        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_1"},
            {"report_url": "http://fake/r2", "report_name": "report_2"},
        ])

        try:
            discover.discover_streams(config, _make_auth_client())
        except Exception:
            pass  # expected – but we can't check streams since it raises not returns

        # Verify that download_xsd was called for both reports (loop continued)
        self.assertEqual(mock_xsd.call_count, 2)

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_multiple_failing_reports_all_listed_in_exception(self, mock_xsd, mock_enrich):
        """When multiple reports fail, all of them are listed in a single exception."""
        mock_xsd.side_effect = [
            _make_http_error(500, "Error A"),
            _make_http_error(403, "Error B"),
        ]

        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_1"},
            {"report_url": "http://fake/r2", "report_name": "report_2"},
        ])
        with self.assertRaises(Exception) as ctx:
            discover.discover_streams(config, _make_auth_client())

        error_msg = str(ctx.exception)
        self.assertIn("report_1", error_msg)
        self.assertIn("report_2", error_msg)
        self.assertIn("2", error_msg)  # "Discovery failed for 2 report(s)"

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_non_http_error_on_download_xsd_is_caught(self, mock_xsd, mock_enrich):
        """Non-HTTP exceptions (e.g. connection error) from download_xsd are also handled."""
        mock_xsd.side_effect = ConnectionError("DNS resolution failed")

        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_1"},
        ])
        with self.assertRaises(Exception) as ctx:
            discover.discover_streams(config, _make_auth_client())

        error_msg = str(ctx.exception)
        self.assertIn("report_1", error_msg)
        self.assertIn("DNS resolution failed", error_msg)

    @patch("tap_workday_raas.discover.enrich_schema_from_data")
    @patch("tap_workday_raas.discover.download_xsd")
    def test_schema_generation_failure_is_caught(self, mock_xsd, mock_enrich):
        """If generate_schema_for_report raises, the report is skipped and error is raised at end."""
        mock_xsd.return_value = "invalid xsd"  # will cause generate_schema_for_report to fail

        config = self._config([
            {"report_url": "http://fake/r1", "report_name": "report_1"},
        ])
        with self.assertRaises(Exception) as ctx:
            discover.discover_streams(config, _make_auth_client())

        error_msg = str(ctx.exception)
        self.assertIn("report_1", error_msg)
