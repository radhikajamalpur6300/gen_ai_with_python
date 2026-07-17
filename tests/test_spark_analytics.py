import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.spark_analytics import SalesAnalytics


class SalesAnalyticsTests(unittest.TestCase):
    def test_analytics_methods_return_dataframes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            (tmp_path / "customers.csv").write_text(
                "customer_id,name\nC001,Alice\n",
                encoding="utf-8",
            )
            (tmp_path / "products.csv").write_text(
                "product_id,product_name,category\nP001,Widget,Tools\n",
                encoding="utf-8",
            )
            (tmp_path / "orders.csv").write_text(
                "order_id,customer_id,product_id,order_date,quantity,unit_price,total_amount\n"
                "O001,C001,P001,2024-01-01,1,10.0,10.0\n",
                encoding="utf-8",
            )

            analytics = SalesAnalytics(data_dir=tmp_path)
            top_customers = analytics.top_customers()
            sales_by_category = analytics.sales_by_category()
            monthly_trends = analytics.monthly_trends()

            self.assertGreaterEqual(top_customers.count(), 1)
            self.assertGreaterEqual(sales_by_category.count(), 1)
            self.assertGreaterEqual(monthly_trends.count(), 1)


if __name__ == "__main__":
    unittest.main()
