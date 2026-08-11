"""
01_ingest_oracle_orders.py
- Oracle ORDERS → lake.bronze.orders_raw (증분 적재)
- 전략: UPDATED_AT watermark 기반 Incremental
- Bronze 원칙: 원본 컬럼 손대지 않고, 수집 메타데이터만 추가
"""
import sys
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

TARGET = "lake.bronze.orders_raw"

spark = SparkSession.builder.appName("ingest-oracle-orders").getOrCreate()

# 1) 마지막 수집 시점(watermark) 조회
try:
    wm = spark.sql(f"SELECT MAX(src_updated_at) AS wm FROM {TARGET}").first()["wm"]
except Exception:
    wm = None
low_watermark = wm.strftime("%Y-%m-%d %H:%M:%S") if wm else "1900-01-01 00:00:00"
print(f">>> low_watermark = {low_watermark}")

# 2) Oracle에서 변경분만 읽기 (pushdown query)
query = f"""
(SELECT ORDER_ID, CUSTOMER_ID, ORDER_DATE, STATUS, AMOUNT, CREATED_AT, UPDATED_AT
   FROM LAKEUSER.ORDERS
  WHERE UPDATED_AT > TO_TIMESTAMP('{low_watermark}', 'YYYY-MM-DD HH24:MI:SS')) t
"""

df = (spark.read.format("jdbc")
      .option("url", "jdbc:oracle:thin:@//localhost:1522/XEPDB1")
      .option("dbtable", query)
      .option("user", "lakeuser")
      .option("password", "lakepass")
      .option("driver", "oracle.jdbc.OracleDriver")
      .option("fetchsize", "10000")
      # 병렬 읽기 (대용량 시 필수 학습 포인트)
      .option("partitionColumn", "ORDER_ID")
      .option("lowerBound", "1")
      .option("upperBound", "100000")
      .option("numPartitions", "4")
      .load())

if df.rdd.isEmpty():
    print(">>> 신규 변경분 없음. 종료")
    spark.stop(); sys.exit(0)

# 3) Bronze 규칙: 원본 보존 + 수집 메타 추가
bronze = (df
    .withColumnRenamed("UPDATED_AT", "src_updated_at")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_system", F.lit("ORACLE_XE"))
    .withColumn("_source_table", F.lit("LAKEUSER.ORDERS"))
    .withColumn("_batch_id", F.lit(datetime.now().strftime("%Y%m%d%H%M%S"))))

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
(bronze.writeTo(TARGET)
    .using("iceberg")
    .partitionedBy(F.days("_ingested_at"))
    .tableProperty("format-version", "2")
    .tableProperty("write.parquet.compression-codec", "zstd")
    .createOrReplace() if not spark.catalog.tableExists(TARGET)
    else bronze.writeTo(TARGET).append())

print(f">>> {bronze.count()} rows appended to {TARGET}")
spark.stop()