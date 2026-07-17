import csv
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.data_generator import generate_fake_data


class DataGeneratorTests(unittest.TestCase):
    """Tests for the fake e-commerce data generator."""

    def test_generate_fake_data_creates_expected_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            result = generate_fake_data(
                output_dir=tmp_dir,
                num_customers=10,
                num_products=5,
                num_orders=15,
            )

            self.assertTrue(Path(result["customers"]).exists())
            self.assertTrue(Path(result["products"]).exists())
            self.assertTrue(Path(result["orders"]).exists())

            with open(result["customers"], newline="", encoding="utf-8") as handle:
                customer_rows = list(csv.DictReader(handle))
            with open(result["products"], newline="", encoding="utf-8") as handle:
                product_rows = list(csv.DictReader(handle))
            with open(result["orders"], newline="", encoding="utf-8") as handle:
                order_rows = list(csv.DictReader(handle))

            self.assertEqual(len(customer_rows), 10)
            self.assertEqual(len(product_rows), 5)
            self.assertEqual(len(order_rows), 15)
            self.assertEqual(customer_rows[0]["customer_id"], "C001")
            self.assertEqual(product_rows[0]["product_id"], "P001")
            self.assertEqual(order_rows[0]["order_id"], "O001")


if __name__ == "__main__":
    unittest.main()
