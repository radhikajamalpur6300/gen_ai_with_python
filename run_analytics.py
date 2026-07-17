from __future__ import annotations

import time
from pathlib import Path

from src.spark_analytics import SalesAnalytics


def main() -> None:
    data_dir = Path("data/raw")
    analytics = SalesAnalytics(data_dir=data_dir)

    try:
        operations = [
            ("top_customers", analytics.top_customers),
            ("sales_by_category", analytics.sales_by_category),
            ("monthly_trends", analytics.monthly_trends),
        ]

        for name, operation in operations:
            start = time.perf_counter()
            result = operation()
            elapsed = time.perf_counter() - start
            print(f"{name}:")
            result.show(truncate=False)
            print(f"Execution time: {elapsed:.4f} seconds")
            print("-" * 40)
    finally:
        analytics.close()


if __name__ == "__main__":
    main()
