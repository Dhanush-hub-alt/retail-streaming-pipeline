import random
import json

from datetime import datetime, timezone
from uuid import uuid4


PRODUCTS = [
    ("P101", "Electronics", 50000),
    ("P102", "Electronics", 20000),
    ("P103", "Accessories", 1500),
    ("P104", "Accessories", 1000),
    ("P105", "Clothing", 800),
    ("P106", "Grocery", 250),
    ("P107", "Home Appliances", 15000),
    ("P108", "Furniture", 12000),
    ("P109", "Sports", 2500),
    ("P110", "Books", 500)
]


CITIES = [
    "Erode",
    "Chennai",
    "Coimbatore",
    "Salem",
    "Madurai",
    "Trichy",
    "Tiruppur",
    "Bangalore",
    "Hyderabad",
    "Mumbai"
]


def generate_transaction(invalid=False):

    product_id, category, unit_price = random.choice(PRODUCTS)

    transaction = {
        "event_id": str(uuid4()),

        "customer_id": f"C{random.randint(1, 500):04d}",

        "product_id": product_id,

        "category": category,

        "city": random.choice(CITIES),

        "quantity": -1 if invalid else random.randint(1, 5),

        "unit_price": unit_price,

        "event_time": datetime.now(timezone.utc).isoformat()
    }

    return transaction


if __name__ == "__main__":

    for i in range(5):

        transaction = generate_transaction()

        print(json.dumps(transaction, indent=4))