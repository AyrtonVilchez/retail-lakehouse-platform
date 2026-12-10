
"""
Configuration for Retail Lakehouse synthetic data generation.
"""

from pathlib import Path

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_OUTPUT_DIR = PROJECT_ROOT / "data" / "samples"

# Reproducibility
RANDOM_SEED = 42

# Dataset volumes
CUSTOMERS_COUNT = 10_000
PRODUCTS_COUNT = 1_000
STORES_COUNT = 20
HISTORICAL_SALES_COUNT = 100_000

# Retail business configuration
COUNTRY = "Peru"
CURRENCY = "PEN"

# Output directory
DATA_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
