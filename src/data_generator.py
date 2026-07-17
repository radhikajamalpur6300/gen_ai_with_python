"""Generate synthetic e-commerce customer, product, and order data."""

from __future__ import annotations

import csv
import logging
from pathlib import Path
from typing import Any

from faker import Faker

from .config import RAW_DATA_DIR, configure_logging

configure_logging()
logger = logging.getLogger(__name__)
fake = Faker()


def _ensure_directory(path: Path) -> None:
    """Create a directory if it does not already exist."""
    path.mkdir(parents=True, exist_ok=True)


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    """Write a list of dictionaries to a CSV file."""
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_fake_data(
    output_dir: str | Path | None = None,
    num_customers: int = 1000,
    num_products: int = 200,
    num_orders: int = 5000,
) -> dict[str, str]:
    """Generate fake customer, product, and order CSV files.

    Args:
        output_dir: Destination directory for generated files.
        num_customers: Number of fake customer records to generate.
        num_products: Number of fake product records to generate.
        num_orders: Number of fake order records to generate.

    Returns:
        A dictionary mapping dataset names to generated file paths.
    """
    target_dir = Path(output_dir) if output_dir is not None else RAW_DATA_DIR
    _ensure_directory(target_dir)

    logger.info("Generating %s customers, %s products, and %s orders", num_customers, num_products, num_orders)

    customers: list[dict[str, Any]] = []
    for index in range(1, num_customers + 1):
        customers.append(
            {
                "customer_id": f"C{index:03d}",
                "name": fake.name(),
                "email": fake.email(),
                "city": fake.city(),
                "country": fake.country(),
            }
        )

    products: list[dict[str, Any]] = []
    for index in range(1, num_products + 1):
        products.append(
            {
                "product_id": f"P{index:03d}",
                "product_name": f"{fake.word().capitalize()} {fake.word().capitalize()}",
                "category": fake.random_element(elements=["Electronics", "Home", "Fashion", "Sports", "Books"]),
                "price": round(fake.pyfloat(min_value=10.0, max_value=500.0, right_digits=2), 2),
            }
        )

    orders: list[dict[str, Any]] = []
    for index in range(1, num_orders + 1):
        customer_id = f"C{(index % num_customers) + 1:03d}" if num_customers else "C001"
        product_id = f"P{(index % num_products) + 1:03d}" if num_products else "P001"
        quantity = fake.random_int(min=1, max=5)
        unit_price = round(fake.pyfloat(min_value=10.0, max_value=500.0, right_digits=2), 2)
        total_amount = round(quantity * unit_price, 2)
        orders.append(
            {
                "order_id": f"O{index:03d}",
                "customer_id": customer_id,
                "product_id": product_id,
                "order_date": fake.date_between(start_date="-730d", end_date="today").isoformat(),
                "quantity": quantity,
                "unit_price": unit_price,
                "total_amount": total_amount,
            }
        )

    customers_path = target_dir / "customers.csv"
    products_path = target_dir / "products.csv"
    orders_path = target_dir / "orders.csv"

    _write_csv(
        customers_path,
        fieldnames=["customer_id", "name", "email", "city", "country"],
        rows=customers,
    )
    _write_csv(
        products_path,
        fieldnames=["product_id", "product_name", "category", "price"],
        rows=products,
    )
    _write_csv(
        orders_path,
        fieldnames=["order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price", "total_amount"],
        rows=orders,
    )

    logger.info("Finished writing generated files to %s", target_dir)
    return {
        "customers": str(customers_path),
        "products": str(products_path),
        "orders": str(orders_path),
    }


if __name__ == "__main__":
    generate_fake_data()
