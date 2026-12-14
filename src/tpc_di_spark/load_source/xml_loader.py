
import xml.etree.ElementTree as ET

from pyspark.sql.types import (
    ArrayType,
    StringType,
    StructField,
    StructType,
)


def _get_child(element, name):
    """Find a direct child by local tag name, ignoring XML namespaces."""
    if element is None:
        return None

    for child in element:
        local_name = child.tag.split("}")[-1]

        if local_name == name:
            return child

    return None


def _get_text(element, name):
    """Get the text of a child element, returning None if missing or empty."""
    child = _get_child(element, name)

    if child is None or child.text is None:
        return None

    value = child.text.strip()

    return value if value else None


def _parse_customer(customer):
    """Parse one Customer element into a Python dictionary."""

    name = _get_child(customer, "Name")
    address = _get_child(customer, "Address")
    contact_info = _get_child(customer, "ContactInfo")
    tax_info = _get_child(customer, "TaxInfo")

    # Parse phone numbers
    phone_numbers = {}

    for phone_name in ["C_PHONE_1", "C_PHONE_2", "C_PHONE_3"]:
        phone = _get_child(contact_info, phone_name)

        if phone is None:
            phone_numbers[phone_name] = None
        else:
            phone_numbers[phone_name] = {
                "C_CTRY_CODE": _get_text(phone, "C_CTRY_CODE"),
                "C_AREA_CODE": _get_text(phone, "C_AREA_CODE"),
                "C_LOCAL": _get_text(phone, "C_LOCAL"),
                "C_EXT": _get_text(phone, "C_EXT"),
            }

    # Parse all accounts belonging to this customer
    accounts = []

    for account in customer:
        if account.tag.split("}")[-1] != "Account":
            continue

        accounts.append({
            "CA_ID": account.get("CA_ID"),
            "CA_TAX_ST": account.get("CA_TAX_ST"),
            "CA_B_ID": _get_text(account, "CA_B_ID"),
            "CA_NAME": _get_text(account, "CA_NAME"),
        })

    return {
        "C_ID": customer.get("C_ID"),
        "C_TAX_ID": customer.get("C_TAX_ID"),
        "C_GNDR": customer.get("C_GNDR"),
        "C_TIER": customer.get("C_TIER"),
        "C_DOB": customer.get("C_DOB"),

        "Name": {
            "C_L_NAME": _get_text(name, "C_L_NAME"),
            "C_F_NAME": _get_text(name, "C_F_NAME"),
            "C_M_NAME": _get_text(name, "C_M_NAME"),
        } if name is not None else None,

        "Address": {
            "C_ADLINE1": _get_text(address, "C_ADLINE1"),
            "C_ADLINE2": _get_text(address, "C_ADLINE2"),
            "C_ZIPCODE": _get_text(address, "C_ZIPCODE"),
            "C_CITY": _get_text(address, "C_CITY"),
            "C_STATE_PROV": _get_text(address, "C_STATE_PROV"),
            "C_CTRY": _get_text(address, "C_CTRY"),
        } if address is not None else None,

        "ContactInfo": {
            "C_PRIM_EMAIL": _get_text(contact_info, "C_PRIM_EMAIL"),
            "C_ALT_EMAIL": _get_text(contact_info, "C_ALT_EMAIL"),
            **phone_numbers,
        } if contact_info is not None else None,

        "TaxInfo": {
            "C_LCL_TX_ID": _get_text(tax_info, "C_LCL_TX_ID"),
            "C_NAT_TX_ID": _get_text(tax_info, "C_NAT_TX_ID"),
        } if tax_info is not None else None,

        "Account": accounts,
    }


def _parse_customer_mgmt_xml(file_path):
    """Parse CustomerMgmt.xml into one dictionary per Action."""

    tree = ET.parse(str(file_path))
    root = tree.getroot()

    records = []

    for action in root.findall("{*}Action"):

        customer = _get_child(action, "Customer")

        if customer is None:
            continue

        records.append({
            "ActionType": action.get("ActionType"),
            "ActionTS": action.get("ActionTS"),
            "Customer": _parse_customer(customer),
        })

    return records


def get_customer_mgmt_schema():
    """Define the Spark schema for CustomerMgmt.xml."""

    string = StringType()

    phone_schema = StructType([
        StructField("C_CTRY_CODE", string, True),
        StructField("C_AREA_CODE", string, True),
        StructField("C_LOCAL", string, True),
        StructField("C_EXT", string, True),
    ])

    account_schema = StructType([
        StructField("CA_ID", string, True),
        StructField("CA_TAX_ST", string, True),
        StructField("CA_B_ID", string, True),
        StructField("CA_NAME", string, True),
    ])

    customer_schema = StructType([
        StructField("C_ID", string, True),
        StructField("C_TAX_ID", string, True),
        StructField("C_GNDR", string, True),
        StructField("C_TIER", string, True),
        StructField("C_DOB", string, True),

        StructField("Name", StructType([
            StructField("C_L_NAME", string, True),
            StructField("C_F_NAME", string, True),
            StructField("C_M_NAME", string, True),
        ]), True),

        StructField("Address", StructType([
            StructField("C_ADLINE1", string, True),
            StructField("C_ADLINE2", string, True),
            StructField("C_ZIPCODE", string, True),
            StructField("C_CITY", string, True),
            StructField("C_STATE_PROV", string, True),
            StructField("C_CTRY", string, True),
        ]), True),

        StructField("ContactInfo", StructType([
            StructField("C_PRIM_EMAIL", string, True),
            StructField("C_ALT_EMAIL", string, True),
            StructField("C_PHONE_1", phone_schema, True),
            StructField("C_PHONE_2", phone_schema, True),
            StructField("C_PHONE_3", phone_schema, True),
        ]), True),

        StructField("TaxInfo", StructType([
            StructField("C_LCL_TX_ID", string, True),
            StructField("C_NAT_TX_ID", string, True),
        ]), True),

        StructField("Account", ArrayType(account_schema), True),
    ])

    return StructType([
        StructField("ActionType", string, True),
        StructField("ActionTS", string, True),
        StructField("Customer", customer_schema, True),
    ])
