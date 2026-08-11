"""
10_ingest_oracle_orders_v2.py
- Oracle ORDERS → lake.bronze.orders_raw (증분 적재)
- 전략: UPDATED_AT watermark 기반 Incremental (마이크로초 정밀도 + >= + 경계 dedup)
- Bronze 원칙: 원본 컬럼 손대지 않고, 수집 메타데이터만 추가

개선 이력
  (b) Oracle 왕복 3회(12쿼리) → 1회(4쿼리)
      : df.rdd.isEmpty() 제거, persist() 후 단일 count(), 적재 결과는 Iceberg 메타에서 확인
  (c) watermark 초 단위 절삭 → 마이크로초(FF6) 유지 + '>=' + 경계 anti-join dedup
      : BRONZE_DEDUP=off 로 끄면 중복을 의도적으로 재현 가능(Silver MERGE INTO 실습용)
  (d) 광범위한 except Exception 제거
      : 카탈로그 헬스체크 → tableExists() 분기. Nessie 장애는 조용히 넘어가지 않고 즉시 실패
"""
import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

# ──────────────────────────────────────────────────────────────
# 설정
# ──────────────────────────────────────────────────────────────
CATALOG = "lake"
NAMESPACE = f"{CATALOG}.bronze"
TARGET = f"{NAMESPACE}.orders_raw"

JDBC_URL = "jdbc:oracle:thin:@//localhost:1522/XEPDB1"
JDBC_USER = "lakeuser"
JDBC_PASSWORD = "lakepass"
JDBC_DRIVER = "oracle.jdbc.OracleDriver"
SOURCE_TABLE = "LAKEUSER.ORDERS"

# 병렬 읽기 파라미터. 실 환경에서는 MIN/MAX(ORDER_ID)를 한 번 조회해 동적으로 잡을 것.
# 고정값을 쓰면 upperBound 초과 행이 전부 마지막 파티션으로 몰려 skew가 발생한다.
PARTITION_COLUMN = "ORDER_ID"
LOWER_BOUND = "1"
UPPER_BOUND = "100000"
NUM_PARTITIONS = 4

# watermark 포맷: Python %f(6자리 마이크로초) ↔ Oracle FF6 을 짝으로 유지
WM_PY_FMT = "%Y-%m-%d %H:%M:%S.%f"
WM_ORA_FMT = "YYYY-MM-DD HH24:MI:SS.FF6"
INIT_WATERMARK = "1900-01-01 00:00:00.000000"

# 경계 중복 제거 스위치. 'off'로 두면 중복이 그대로 쌓인다(Silver MERGE INTO 실습용).
DEDUP_BOUNDARY = os.getenv("BRONZE_DEDUP", "on").strip().lower() != "off"


# ──────────────────────────────────────────────────────────────
# (d) 카탈로그 헬스체크 : 테이블 부재(정상)와 Nessie 장애(비정상)를 분리
# ──────────────────────────────────────────────────────────────
def assert_catalog_alive(spark: SparkSession) -> None:
    """
    카탈로그에 실제로 도달 가능한지 먼저 확인한다.
    여기서 예외가 나면 그대로 전파시켜 잡을 죽인다.
    이 단계를 건너뛰고 tableExists()만 믿으면, 카탈로그가 죽었을 때
    '테이블 없음'으로 오인해 전체 적재를 조용히 수행하게 된다.
    """
    try:
        spark.sql(f"SHOW NAMESPACES IN {CATALOG}").collect()
    except Exception:
        print(
            f"[FATAL] 카탈로그 '{CATALOG}' 에 접근할 수 없습니다. "
            f"Nessie / MinIO 컨테이너 상태와 catalog 설정을 확인하세요.",
            file=sys.stderr,
        )
        raise  # 절대 삼키지 않는다


def main() -> int:
    spark = SparkSession.builder.appName("ingest-oracle-orders").getOrCreate()

    assert_catalog_alive(spark)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")

    # ── 1) watermark 조회 : 테이블 존재 여부로만 분기 ──────────────
    table_exists = spark.catalog.tableExists(TARGET)

    wm = None
    if table_exists:
        # 이 SELECT가 실패하면 스키마 문제나 카탈로그 문제이므로 실패시키는 게 맞다.
        wm = spark.sql(f"SELECT MAX(src_updated_at) AS wm FROM {TARGET}").first()["wm"]

    # (c) 초 단위로 자르지 않고 마이크로초까지 살린다
    low_watermark = wm.strftime(WM_PY_FMT) if wm else INIT_WATERMARK
    print(f">>> table_exists = {table_exists}")
    print(f">>> low_watermark = {low_watermark}  (dedup={'on' if DEDUP_BOUNDARY else 'OFF'})")

    # ── 2) Oracle에서 변경분 읽기 ────────────────────────────────
    # (c) '>' 대신 '>=' : 같은 타임스탬프를 가진 행을 누락시키지 않는다.
    #     대신 경계 구간에서 중복이 생기므로 아래 anti-join으로 제거한다.
    #     ※ UPDATED_AT이 DATE 타입이면 소수초가 없어 FF6는 항상 .000000이 된다.
    #        그 경우 '>=' + dedup 조합이 특히 중요하다.
    pushdown = f"""
    (SELECT ORDER_ID, CUSTOMER_ID, ORDER_DATE, STATUS, AMOUNT, CREATED_AT, UPDATED_AT
       FROM {SOURCE_TABLE}
      WHERE UPDATED_AT >= TO_TIMESTAMP('{low_watermark}', '{WM_ORA_FMT}')) t
    """

    df = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", pushdown)
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .option("driver", JDBC_DRIVER)
        .option("fetchsize", "10000")
        .option("partitionColumn", PARTITION_COLUMN)
        .option("lowerBound", LOWER_BOUND)
        .option("upperBound", UPPER_BOUND)
        .option("numPartitions", str(NUM_PARTITIONS))
        .load()
    )

    # ── 3) (c) 경계 구간 dedup ──────────────────────────────────
    # '>=' 로 읽었으므로 중복 후보는 src_updated_at == low_watermark 인 행뿐이다.
    # 그 좁은 구간만 Bronze에서 읽어 left_anti join → 전체 스캔이 아니라 저렴하다.
    if table_exists and wm is not None and DEDUP_BOUNDARY:
        already = spark.sql(
            f"""
            SELECT DISTINCT ORDER_ID
              FROM {TARGET}
             WHERE src_updated_at = TIMESTAMP '{low_watermark}'
            """
        )
        df = df.join(already, on="ORDER_ID", how="left_anti")

    # ── 4) Bronze 규칙 : 원본 보존 + 수집 메타 추가 ───────────────
    batch_id = datetime.now().strftime("%Y%m%d%H%M%S")

    bronze = (
        df.withColumnRenamed("UPDATED_AT", "src_updated_at")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit("ORACLE_XE"))
        .withColumn("_source_table", F.lit(SOURCE_TABLE))
        .withColumn("_batch_id", F.lit(batch_id))
    )

    # ── 5) (b) Oracle은 딱 한 번만 읽는다 ────────────────────────
    # persist 후 첫 action(count)에서만 JDBC가 실제로 열리고,
    # 이어지는 write는 캐시에서 읽는다. 4파티션 × 1회 = Oracle 쿼리 4건.
    # (기존: isEmpty + write + count = 4 × 3 = 12건)
    bronze.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        row_count = bronze.count()
        print(f">>> source rows to ingest = {row_count}")

        if row_count == 0 and table_exists:
            print(">>> 신규 변경분 없음. 종료")
            return 0

        # 첫 실행인데 0건이어도 스키마는 만들어 둔다(다음 실행의 watermark 분기가 깔끔해짐)
        if not table_exists:
            (
                bronze.writeTo(TARGET)
                .using("iceberg")
                .partitionedBy(F.days("_ingested_at"))
                .tableProperty("format-version", "2")
                .tableProperty("write.parquet.compression-codec", "zstd")
                .create()  # createOrReplace() 아님 : 기존 데이터 유실 방지
            )
            print(f">>> created {TARGET}")
        else:
            bronze.writeTo(TARGET).append()
    finally:
        bronze.unpersist()

    # ── 6) (b) 적재 건수는 Oracle이 아니라 Iceberg 메타에서 확인 ──
    # snapshots 메타 테이블은 데이터 파일을 읽지 않으므로 사실상 공짜다.
    snap = spark.sql(
        f"""
        SELECT snapshot_id,
               summary['added-records']    AS added_records,
               summary['added-data-files'] AS added_files
          FROM {TARGET}.snapshots
         ORDER BY committed_at DESC
         LIMIT 1
        """
    ).first()

    print(
        f">>> batch_id={batch_id} | snapshot={snap['snapshot_id']} | "
        f"added_records={snap['added_records']} | added_files={snap['added_files']}"
    )

    # 배치 단위로 다시 세고 싶다면(전체 스캔이라 비쌈):
    # spark.sql(f"SELECT COUNT(*) AS c FROM {TARGET} WHERE _batch_id = '{batch_id}'").show()
    return 0


if __name__ == "__main__":
    code = 1
    try:
        code = main()
    finally:
        SparkSession.getActiveSession() and SparkSession.getActiveSession().stop()
    sys.exit(code)