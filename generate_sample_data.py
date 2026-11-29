"""Generate a SAMPLE dataset with the schema of homework 3.

This is NOT the course data. It exists so the solution can be run and checked
before the real users.csv, purchases.csv and products.csv are downloaded from
the LMS. Output is deterministic (fixed seed). Some cells are left empty on
purpose so that the cleaning step has something to remove.

    python solution/generate_sample_data.py [output_dir]
"""

import csv
import random
import sys
from datetime import date, timedelta
from pathlib import Path

SEED = 3
N_USERS = 60
N_PURCHASES = 300
MISSING_RATE = 0.05

CATEGORIES = {
    "Electronics": [("Laptop", 899.99), ("Headphones", 59.90), ("Smartphone", 649.00), ("Tablet", 329.50)],
    "Clothing": [("T-Shirt", 14.99), ("Jeans", 49.90), ("Jacket", 119.00), ("Sneakers", 79.95)],
    "Beauty": [("Shampoo", 6.49), ("Perfume", 54.00), ("Face Cream", 18.75), ("Lipstick", 11.20)],
    "Home": [("Desk Lamp", 24.90), ("Blanket", 34.50), ("Coffee Maker", 89.00), ("Cookware Set", 129.99)],
    "Sports": [("Yoga Mat", 21.00), ("Dumbbells", 45.50), ("Football", 19.99), ("Bicycle Helmet", 39.90)],
}


def blank_some(rows, columns, rng):
    """Empty one random cell in roughly MISSING_RATE of the rows (at least one row)."""
    chosen = [row for row in rows if rng.random() < MISSING_RATE] or [rng.choice(rows)]
    for row in chosen:
        row[rng.choice(columns)] = ""
    return rows


def write(path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=header)
        writer.writeheader()
        writer.writerows(rows)
    print(f"{path}: {len(rows)} rows")


def main():
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "data/sample_generated")
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(SEED)

    users = [
        {
            "user_id": i,
            "name": f"User_{i}",
            "age": rng.randint(16, 60),
            "email": f"user{i}@example.com",
        }
        for i in range(1, N_USERS + 1)
    ]

    products = []
    for category, items in CATEGORIES.items():
        for name, price in items:
            products.append(
                {
                    "product_id": len(products) + 1,
                    "product_name": name,
                    "category": category,
                    "price": price,
                }
            )

    start = date(2026, 1, 1)
    purchases = [
        {
            "purchase_id": i,
            "user_id": rng.randint(1, N_USERS),
            "product_id": rng.randint(1, len(products)),
            "date": (start + timedelta(days=rng.randint(0, 270))).isoformat(),
            "quantity": rng.randint(1, 5),
        }
        for i in range(1, N_PURCHASES + 1)
    ]

    write(out / "users.csv", ["user_id", "name", "age", "email"],
          blank_some(users, ["name", "age", "email"], rng))
    write(out / "products.csv", ["product_id", "product_name", "category", "price"],
          blank_some(products, ["product_name", "category", "price"], rng))
    write(out / "purchases.csv", ["purchase_id", "user_id", "product_id", "date", "quantity"],
          blank_some(purchases, ["user_id", "product_id", "date", "quantity"], rng))


if __name__ == "__main__":
    main()
