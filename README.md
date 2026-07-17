# E-commerce Data Pipeline with Python and PySpark

This project generates synthetic e-commerce data and analyzes it with PySpark to uncover business insights such as top products, top customers, and sales trends.

## Project purpose
- Create fake customer, product, and order data for testing and demos
- Store generated raw CSV files under the data/raw folder
- Analyze the data with PySpark and save results under data/processed

## Folder structure
```text
.
├── data/
│   ├── raw/
│   └── processed/
├── notebooks/
├── src/
│   ├── __init__.py
│   ├── config.py
│   ├── data_generator.py
│   └── spark_analytics.py
├── tests/
│   └── test_data_generator.py
├── .gitignore
├── README.md
└── requirements.txt
```

## Setup
1. Create and activate a virtual environment.
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
3. Generate data:
   ```bash
   python -m src.data_generator
   ```
4. Run analysis:
   ```bash
   python -m src.spark_analytics
   ```

## Notes
- The project uses Faker for synthetic data generation.
- PySpark is used for distributed-style data analysis on local mode.
