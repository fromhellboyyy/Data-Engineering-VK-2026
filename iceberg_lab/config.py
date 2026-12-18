import os
from pathlib import Path

BASE = Path(__file__).resolve().parent

STORAGE = os.getenv("STORAGE", "s3")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://host.docker.internal:9000")
S3_KEY = os.getenv("S3_KEY", "admin")
S3_SECRET = os.getenv("S3_SECRET", "password123")
BUCKET = os.getenv("BUCKET", "lakehouse")

CATALOG_DB = BASE / "catalog" / "iceberg_catalog.db"
JSON_DIR = BASE / "data" / "json_files"
CSV_PATH = BASE / "data" / "vacancies.csv"
HW3_RESULTS = BASE / "hw3" / "mapreduce_results.json"
OUT_DIR = BASE / "results"

BRONZE = "bronze.vacancies"
SILVER = "silver.vacancies_csharp"
GOLD = "gold.skill_stacks"

KEYWORDS = ["c#", ".net", "c sharp", "asp.net", "entity framework", "wpf", "xamarin", "maui"]

RUB_CURRENCIES = ("RUR", "RUB")
NET_FACTOR = 0.87
SALARY_MIN = 10_000
SALARY_MAX = 2_000_000
