import json

from datetime import datetime
from decimal import Decimal, InvalidOperation
from uuid import UUID


REQUIRED_FIELDS = [
    "event_id",
    "customer_id",
    "product_id",
    "category",
    "city",
    "quantity",
    "unit_price",
    "event_time"
]


def validate_transaction(raw_payload):

    # 1. Validate JSON format

    try:
        transaction = json.loads(
            bytes(raw_payload).decode("utf-8"),
            parse_float=Decimal
        )

    except (TypeError, ValueError, UnicodeError):
        return None, "Invalid JSON format"


    # 2. Validate object type

    if not isinstance(transaction, dict):
        return None, "Transaction must be a JSON object"


    # 3. Check required fields

    for field in REQUIRED_FIELDS:

        if field not in transaction:
            return None, f"Missing field: {field}"

        if transaction[field] is None:
            return None, f"Null value: {field}"


    # 4. Validate Event ID

    try:

        transaction["event_id"] = str(
            UUID(transaction["event_id"])
        )

    except (ValueError, TypeError, AttributeError):

        return None, "Invalid Event ID UUID"


    # 5. Validate text fields

    text_fields = [
        "customer_id",
        "product_id",
        "category",
        "city"
    ]

    for field in text_fields:

        value = transaction[field]

        if not isinstance(value, str):

            return None, f"Invalid text field: {field}"

        if not value.strip() or "\x00" in value:

            return None, f"Invalid text field: {field}"

        try:
            value.encode("utf-8")
        except UnicodeError:
            return None, f"Invalid text encoding: {field}"

        transaction[field] = value.strip()


    # 6. Validate Quantity

    quantity = transaction["quantity"]

    if type(quantity) is not int:

        return None, "Quantity must be an integer"

    if quantity <= 0 or quantity > 2147483647:

        return None, "Quantity must be a positive 32-bit integer"


    # 7. Validate Unit Price

    try:

        value = transaction["unit_price"]

        if isinstance(value, bool):
            return None, "Invalid unit price"

        price = Decimal(str(value))

        if not price.is_finite():

            return None, "Invalid unit price"

        if price <= 0 or price > Decimal("9999999999.99"):

            return None, "Unit price out of range"

        if price != price.quantize(Decimal("0.01")):

            return None, "Unit price exceeds two decimal places"

        transaction["unit_price"] = price

    except (InvalidOperation, ValueError, TypeError):

        return None, "Invalid unit price"


    # 8. Validate Timestamp

    try:

        event_time = datetime.fromisoformat(
            transaction["event_time"]
        )

        if event_time.utcoffset() is None:

            return None, "Timestamp must contain timezone"

        transaction["event_time"] = event_time

    except (ValueError, TypeError, OverflowError):

        return None, "Invalid timestamp"


    # Transaction passed all validation rules

    return transaction, None