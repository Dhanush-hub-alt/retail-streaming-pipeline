
import json

import pytest

from retail_pipeline.validation import validate_transaction


@pytest.fixture
def valid_transaction():
    return {
        "event_id": "550e8400-e29b-41d4-a716-446655440000",
        "customer_id": "C1001",
        "product_id": "P101",
        "category": "Electronics",
        "city": "Chennai",
        "quantity": 2,
        "unit_price": 1500.00,
        "event_time": "2026-12-14T10:00:00+00:00"
    }


def encode_transaction(transaction):
    return json.dumps(transaction).encode("utf-8")


def test_valid_transaction(valid_transaction):

    result, error = validate_transaction(
        encode_transaction(valid_transaction)
    )

    assert result is not None
    assert error is None


@pytest.mark.parametrize("quantity", [-1, 0, "two"])
def test_invalid_quantity(valid_transaction, quantity):

    valid_transaction["quantity"] = quantity

    result, error = validate_transaction(
        encode_transaction(valid_transaction)
    )

    assert result is None
    assert error is not None


@pytest.mark.parametrize("price", [-100, 0, "invalid"])
def test_invalid_price(valid_transaction, price):

    valid_transaction["unit_price"] = price

    result, error = validate_transaction(
        encode_transaction(valid_transaction)
    )

    assert result is None
    assert error is not None


def test_invalid_event_id(valid_transaction):

    valid_transaction["event_id"] = "INVALID-ID"

    result, error = validate_transaction(
        encode_transaction(valid_transaction)
    )

    assert result is None
    assert error is not None


def test_missing_customer_id(valid_transaction):

    del valid_transaction["customer_id"]

    result, error = validate_transaction(
        encode_transaction(valid_transaction)
    )

    assert result is None
    assert error is not None


def test_missing_product_id(valid_transaction):

    del valid_transaction["product_id"]

    result, error = validate_transaction(
        encode_transaction(valid_transaction)
    )

    assert result is None
    assert error is not None


def test_invalid_timestamp(valid_transaction):

    valid_transaction["event_time"] = "invalid-date"

    result, error = validate_transaction(
        encode_transaction(valid_transaction)
    )

    assert result is None
    assert error is not None


def test_malformed_json():

    result, error = validate_transaction(
        b"invalid-json"
    )

    assert result is None
    assert error is not None


def test_empty_transaction():

    result, error = validate_transaction(b"{}")

    assert result is None
    assert error is not None


def test_invalid_json_structure():

    result, error = validate_transaction(b"[]")

    assert result is None
    assert error is not None
