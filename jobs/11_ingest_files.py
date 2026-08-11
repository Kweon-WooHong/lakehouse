"""
11_ingest_files.py
- Batch Ingestion : File → Bronze
- Bronze 원칙: 원본 컬럼 손대지 않고, 수집 메타데이터만 추가
"""
from pyspark.sql import SparkSession, functions as F
import os
import pathlib

spark = SparkSession.builder.appName("ingest-files").getOrCreate()
#LANDING = os.path.expanduser("~/lakehouse/landing")
LANDING = pathlib.Path(__file__).resolve().parent.parent / "landing"

# ---- CSV: 스키마 명시(운영에서는 inferSchema 금지) ----
from pyspark.sql.types import (StructType, StructField, IntegerType,
                               StringType, DecimalType, DateType)
product_schema = StructType([
    StructField("product_id", IntegerType()),
    StructField("name", StringType()),
    StructField("category", StringType()),
    StructField("price", DecimalType(12, 2)),
    StructField("reg_date", DateType()),
])

# .csv(f"{LANDING}/product/") for Linux
prod = (spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt")
        .schema(product_schema)
        .csv(f"{LANDING}\\product\\")
        .withColumn("_src_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp()))

prod.writeTo("lake.bronze.product_raw").using("iceberg").createOrReplace()

# ---- JSON: 중첩 구조는 Bronze에서 그대로 보존 ----
# .json(f"{LANDING}/weblog/") for Linux
log = (spark.read.json(f"{LANDING}\\weblog\\")
       .withColumn("_src_file", F.input_file_name())
       .withColumn("_ingested_at", F.current_timestamp()))

(log.writeTo("lake.bronze.weblog_raw")
    .using("iceberg")
    .partitionedBy(F.days("_ingested_at"))
    .createOrReplace())

spark.sql("SELECT count(*) FROM lake.bronze.product_raw").show()
spark.sql("SELECT count(*) FROM lake.bronze.weblog_raw").show()
spark.stop()