"""Generate realistic-ish Walmart POS transaction events."""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timezone


CITIES = [
    ("Dallas", "TX"),
    ("Austin", "TX"),
    ("Houston", "TX"),
    ("Chicago", "IL"),
    ("Phoenix", "AZ"),
    ("Atlanta", "GA"),
    ("Denver", "CO"),
    ("Seattle", "WA"),
]

PRODUCTS = [
    ("PROD_001", "Organic Milk", "Grocery", 4.99),
    ("PROD_002", "Bananas", "Grocery", 1.49),
    ("PROD_003", "Paper Towels", "Household", 12.99),
    ("PROD_004", "Bluetooth Speaker", "Electronics", 39.99),
    ("PROD_005", "Kids T-Shirt", "Apparel", 8.99),
    ("PROD_006", "Dog Food", "Pets", 22.49),
    ("PROD_007", "Shampoo", "Health & Beauty", 6.79),
    ("PROD_008", "Coffee Pods", "Grocery", 14.99),
    ("PROD_009", "Notebook", "Office", 3.49),
    ("PROD_010", "LED Bulb Pack", "Home Improvement", 11.99),
]

PAYMENT_METHODS = ["card", "cash", "mobile_wallet", "gift_card"]


class TransactionGenerator:
    """Creates one independent POS transaction event at a time."""

    def __init__(self, store_count: int = 500) -> None:
        self.store_count = store_count

    def generate(self) -> dict:
        product_id, product_name, category, base_price = random.choice(PRODUCTS)
        city, state = random.choice(CITIES)
        quantity = random.randint(1, 6)
        unit_price = round(base_price * random.uniform(0.9, 1.1), 2)

        return {
            "transaction_id": f"TXN-{uuid.uuid4()}",
            "store_id": f"STORE_{random.randint(1, self.store_count):03d}",
            "store_city": city,
            "store_state": state,
            "product_id": product_id,
            "product_name": product_name,
            "category": category,
            "quantity": quantity,
            "unit_price": unit_price,
            "payment_method": random.choice(PAYMENT_METHODS),
            "event_time": datetime.now(timezone.utc).isoformat(),
        }
