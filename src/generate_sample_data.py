"""Generate synthetic messy sample data for local testing."""
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import argparse
import os
import json


def generate_customers(n_customers: int = 1000):
    """Generate messy customer data with inconsistent formatting."""
    customer_ids = [f"C{str(i).zfill(6)}" for i in range(1, n_customers + 1)]

    names = [
        "Alice Johnson", "Bob Smith", "Charlie Brown", "Diana Prince",
        "Eve Wilson", "Frank Miller", "Grace Lee", "Henry Davis"
    ] * (n_customers // 8 + 1)
    names = names[:n_customers]

    # Messy emails: some missing, some malformed
    emails = []
    for i in range(n_customers):
        if i % 10 == 0:
            emails.append(None)  # Some nulls
        elif i % 7 == 0:
            emails.append(f"broken_email_{i}")  # Malformed
        else:
            emails.append(f"customer{i}@example.com")

    # Inconsistent country casing
    countries = np.random.choice(
        ["USA", "usa", "United States", "Canada", "CANADA", "UK", "united kingdom", "France", None],
        n_customers
    )

    created_at = [
        datetime(2023, 1, 1) + timedelta(days=int(i * 365 / n_customers))
        for i in range(n_customers)
    ]

    df = pd.DataFrame({
        "customer_id": customer_ids,
        "name": names,
        "email": emails,
        "country": countries,
        "created_at": created_at,
    })
    return df


def generate_products(n_products: int = 500):
    """Generate messy product data with string prices."""
    product_ids = [f"P{str(i).zfill(6)}" for i in range(1, n_products + 1)]

    categories = np.random.choice(
        ["Electronics", "ELECTRONICS", "Clothing", "clothing", "Books", "Home"],
        n_products
    )
    brands = np.random.choice(
        ["BrandA", "Brand A", "BrandB", "BrandC", None],
        n_products
    )
    names = [f"Product {i}" for i in range(1, n_products + 1)]

    # Prices as strings (some malformed)
    prices = []
    for i in range(n_products):
        if i % 20 == 0:
            prices.append("invalid_price")  # Malformed
        else:
            prices.append(str(round(np.random.uniform(10, 1000), 2)))

    df = pd.DataFrame({
        "product_id": product_ids,
        "name": names,
        "category": categories,
        "brand": brands,
        "unit_price": prices,
    })
    return df


def generate_orders(n_orders: int = 100000, n_customers: int = 1000, n_products: int = 500):
    """Generate messy order data with duplicates, negatives, and future dates."""
    order_ids = [f"O{str(i).zfill(8)}" for i in range(1, n_orders + 1)]
    customer_ids = np.random.choice(
        [f"C{str(i).zfill(6)}" for i in range(1, n_customers + 1)],
        n_orders
    )
    product_ids = np.random.choice(
        [f"P{str(i).zfill(6)}" for i in range(1, n_products + 1)],
        n_orders
    )

    # Quantities: mostly positive, some negative
    quantities = np.random.choice(
        list(range(1, 100)) + list(range(-10, 0)),  # 90% positive, 10% negative
        n_orders
    )

    prices = np.random.uniform(10, 500, n_orders)

    # Dates: mostly recent, some in future
    base_date = datetime(2024, 1, 1)
    dates = [
        base_date + timedelta(days=int(np.random.normal(200, 100)))
        for _ in range(n_orders)
    ]

    df = pd.DataFrame({
        "order_id": order_ids,
        "customer_id": customer_ids,
        "product_id": product_ids,
        "quantity": quantities,
        "unit_price": prices,
        "order_date": dates,
    })

    # Add ~2% duplicates
    n_duplicates = int(n_orders * 0.02)
    if n_duplicates > 0:
        dup_indices = np.random.choice(len(df), n_duplicates, replace=False)
        duplicates = df.iloc[dup_indices].copy()
        df = pd.concat([df, duplicates], ignore_index=True)

    return df


def generate_web_events(n_events: int = 50000, n_customers: int = 1000):
    """Generate semi-structured web event data."""
    event_ids = [f"E{str(i).zfill(8)}" for i in range(1, n_events + 1)]
    customer_ids = np.random.choice(
        [f"C{str(i).zfill(6)}" for i in range(1, n_customers + 1)],
        n_events
    )
    event_types = np.random.choice(
        ["page_view", "add_to_cart", "purchase", "click"],
        n_events
    )

    base_date = datetime(2024, 1, 1)
    dates = [
        base_date + timedelta(days=int(np.random.normal(200, 100)))
        for _ in range(n_events)
    ]

    events = []
    for i in range(n_events):
        event = {
            "event_id": event_ids[i],
            "customer_id": customer_ids[i],
            "event_type": event_types[i],
            "event_date": dates[i].isoformat(),
            "properties": {
                "device": np.random.choice(["mobile", "desktop", "tablet"]),
                "page": np.random.choice(["/home", "/products", "/checkout"]),
                "referrer": np.random.choice([None, "google", "facebook", "direct"]),
            }
        }
        events.append(event)

    return events


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic ETL sample data")
    parser.add_argument("--customers", type=int, default=1000, help="Number of customers")
    parser.add_argument("--products", type=int, default=500, help="Number of products")
    parser.add_argument("--orders", type=int, default=100000, help="Number of orders")
    parser.add_argument("--events", type=int, default=50000, help="Number of web events")
    parser.add_argument("--out", type=str, default="data/raw", help="Output directory")

    args = parser.parse_args()

    os.makedirs(args.out, exist_ok=True)

    print("Generating customers...")
    customers_df = generate_customers(args.customers)
    customers_df.to_csv(f"{args.out}/customers.csv", index=False)
    print(f"  ✓ {len(customers_df)} customers")

    print("Generating products...")
    products_df = generate_products(args.products)
    products_df.to_csv(f"{args.out}/products.csv", index=False)
    print(f"  ✓ {len(products_df)} products")

    print("Generating orders...")
    orders_df = generate_orders(args.orders, args.customers, args.products)
    orders_df.to_csv(f"{args.out}/orders.csv", index=False)
    print(f"  ✓ {len(orders_df)} orders")

    print("Generating web events...")
    events = generate_web_events(args.events, args.customers)
    with open(f"{args.out}/web_events.jsonl", "w") as f:
        for event in events:
            f.write(json.dumps(event) + "\n")
    print(f"  ✓ {len(events)} web events")

    print(f"\n✓ Sample data generated to {args.out}/")


if __name__ == "__main__":
    main()
