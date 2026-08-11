"""
11_ingest_files_v2.py
- Batch Ingestion : File → Bronze (Iceberg)
- Bronze 원칙: 원본 컬럼 손대지 않고, 수집 메타데이터만 추가

개선 사항
  (1) _corrupt 컬럼을 스키마에 선언 → PERMISSIVE 모드가 실제로 동작
  (2) CREATE NAMESPACE IF NOT EXISTS lake.bronze
  (3) createOrReplace() → tableExists 분기 + append() 기본 (--write-mode 로 전환)
  (4) 경로는 as_posix() 로 forward slash 통일 (OS 분기 주석 제거)
  (5) LANDING 경로 사전 검증 + 파일 목록 확인 후 진행
  (6) JSON 스키마 드리프트 방지: 스키마 1회 추론 후 고정(freeze) / 또는 원문 문자열 보존

실행 예)
  spark-submit 11_ingest_files_v2.py
  spark-submit 11_ingest_files_v2.py --write-mode overwrite
  spark-submit 11_ingest_files_v2.py --json-mode raw_text --archive
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import pathlib
import shutil
import sys

from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import (StructType, StructField, IntegerType,
                               StringType, DecimalType, DateType)

# ────────────────────────── 설정 ──────────────────────────
CATALOG = "lake"
NAMESPACE = "bronze"
NS_FQN = f"{CATALOG}.{NAMESPACE}"
CORRUPT_COL = "_corrupt"  # (1)

BASE = pathlib.Path(__file__).resolve().parent.parent
# (5) landing 위치가 다르면 이 한 줄만 고치면 됩니다.
#     예) 메모대로 C:\workspace\lakehouse\product 라면 → LANDING_DIR = BASE
LANDING_DIR = BASE / "landing"
ARCHIVE_DIR = BASE / "archive"          # landing 하위에 두면 다음 실행 때 재수집되므로 밖에 둔다
SCHEMA_DIR = BASE / "schemas"           # (6) 고정 스키마 보관 위치

# (4) Hadoop Path 에 넘길 때는 항상 forward slash
LANDING = LANDING_DIR.as_posix()


# ────────────────────────── 스키마 ──────────────────────────
# (1) columnNameOfCorruptRecord 는 "스키마에 선언되어 있을 때만" 채워진다.
product_schema = StructType([
    StructField("product_id", IntegerType()),
    StructField("name", StringType()),
    StructField("category", StringType()),
    StructField("price", DecimalType(12, 2)),
    StructField("reg_date", DateType()),
    StructField(CORRUPT_COL, StringType()),   # ← 반드시 포함
])


# ────────────────────────── 유틸 ──────────────────────────
def log(msg: str) -> None:
    print(f"[{dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


# (2) 카탈로그 헬스 체크
def check_catalog(spark: SparkSession) -> None:
    """카탈로그 헬스체크 ? 설정이 안 되어 있으면 여기서 명확히 죽는다."""
    try:
        spark.sql(f"SHOW NAMESPACES IN {CATALOG}").collect()
        log(f"catalog OK: {CATALOG}")
    except Exception as e:
        sys.exit(
            f"[FATAL] 카탈로그 '{CATALOG}' 에 접근할 수 없습니다.\n"
            f"        spark-defaults.conf 의 spark.sql.catalog.{CATALOG} 설정을 확인하세요.\n"
            f"        원인: {e}"
        )

# (2) 네임스페이스 보장
def ensure_namespace(spark: SparkSession) -> None:
    """(2) 10번 스크립트를 안 돌리고 11번부터 실행해도 되도록."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS_FQN}")
    log(f"namespace ready: {NS_FQN}")


def list_source_files(subdir: str, pattern: str) -> list[pathlib.Path]:
    """(5) 읽기 전에 경로/파일 존재를 먼저 확인한다."""
    src = LANDING_DIR / subdir
    if not src.is_dir():
        log(f"[WARN] 경로 없음, 건너뜀: {src}")
        return []
    files = sorted(p for p in src.rglob(pattern) if p.is_file())
    if not files:
        log(f"[WARN] 대상 파일 0건, 건너뜀: {src}/{pattern}")
    else:
        log(f"{subdir}: {len(files)}개 파일 발견")
    return files


def add_ingest_meta(df: DataFrame) -> DataFrame:
    """Bronze 수집 메타데이터. 원본 컬럼은 건드리지 않는다."""
    return (df
            .withColumn("_src_file", F.input_file_name())
            .withColumn("_ingested_at", F.current_timestamp()))


def write_bronze(spark: SparkSession,
                 df: DataFrame,
                 table: str,
                 partition_by: list | None = None,
                 write_mode: str = "append") -> None:
    """
    (3) 매 실행 전량 교체(createOrReplace) 대신 tableExists 분기.
        - append    : 없으면 create, 있으면 append  (landing 에 파일이 누적되는 구조)
        - overwrite : createOrReplace              (landing = 항상 전체 스냅샷인 구조)
    """
    exists = spark.catalog.tableExists(table)

    if write_mode == "overwrite":
        w = df.writeTo(table).using("iceberg")
        if partition_by:
            w = w.partitionedBy(*partition_by)
        w.createOrReplace()
        log(f"{table} ← createOrReplace (전량 교체)")
        return

    if not exists:
        w = df.writeTo(table).using("iceberg")
        if partition_by:
            w = w.partitionedBy(*partition_by)
        w.create()
        log(f"{table} ← create (신규 생성)")
    else:
        # 파티션 스펙은 생성 시점에만 지정한다. 이후에는 테이블 스펙을 따른다.
        df.writeTo(table).append()
        log(f"{table} ← append")


def show_snapshots(spark: SparkSession, table: str, n: int = 3) -> None:
    """건수는 count(*) 대신 스냅샷 메타데이터로 확인 (10번 스크립트와 동일 패턴)."""
    log(f"--- {table} snapshots ---")
    spark.sql(f"""
        SELECT committed_at,
               snapshot_id,
               operation,
               summary['added-records']  AS added_records,
               summary['total-records']  AS total_records
        FROM {table}.snapshots
        ORDER BY committed_at DESC
        LIMIT {n}
    """).show(truncate=False)


def archive_files(files: list[pathlib.Path], subdir: str) -> None:
    """
    (3) append 패턴의 짝: 처리 완료 파일을 landing 밖으로 이동.
        write 성공 이후에만 호출할 것.
    """
    if not files:
        return
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    dest = ARCHIVE_DIR / subdir / stamp
    dest.mkdir(parents=True, exist_ok=True)
    for f in files:
        shutil.move(str(f), str(dest / f.name))
    log(f"archived {len(files)} files → {dest}")


def freeze_json_schema(spark: SparkSession, path: str, name: str) -> StructType:
    """
    (6) JSON 스키마 드리프트 방지.
        최초 1회만 추론해서 schemas/<name>.json 에 저장하고, 이후에는 그 스키마를 재사용한다.
        → 파일을 두 번 읽지 않고, 실행마다 테이블 스키마가 바뀌지도 않는다.
        스키마를 늘려야 할 땐 저장된 json 을 지우거나 직접 편집한다.
    """
    schema_file = SCHEMA_DIR / f"{name}.json"
    if schema_file.exists():
        schema = StructType.fromJson(json.loads(schema_file.read_text(encoding="utf-8")))
        log(f"schema loaded: {schema_file}")
    else:
        log(f"schema 최초 추론 중... ({path})")
        schema = spark.read.json(path).schema
        SCHEMA_DIR.mkdir(parents=True, exist_ok=True)
        schema_file.write_text(
            json.dumps(schema.jsonValue(), ensure_ascii=False, indent=2),
            encoding="utf-8")
        log(f"schema frozen → {schema_file}")

    # (1) 고정 스키마에도 손상 레코드 컬럼을 붙여준다.
    if CORRUPT_COL not in schema.fieldNames():
        schema = StructType(schema.fields + [StructField(CORRUPT_COL, StringType())])
    return schema


# ────────────────────────── 파이프라인 ──────────────────────────
def ingest_product(spark: SparkSession, args) -> None:
    subdir = "product"
    files = list_source_files(subdir, "*.csv")
    if not files:
        return

    table = f"{NS_FQN}.product_raw"
    prod = (spark.read
            .option("header", True)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", CORRUPT_COL)   # (1) 스키마와 짝을 이룸
            .schema(product_schema)
            .csv(f"{LANDING}/{subdir}/"))                        # (4) forward slash

    write_bronze(spark, add_ingest_meta(prod), table, write_mode=args.write_mode)

    # (1) 손상 레코드 확인은 write 이후 테이블에서. (원본 DF 에 대고 _corrupt 만 조회하면
    #     Spark 가 AnalysisException 을 던진다 ? cache 없이는 허용되지 않는 패턴)
    bad = spark.sql(f"SELECT count(*) AS c FROM {table} "
                    f"WHERE {CORRUPT_COL} IS NOT NULL").first()["c"]
    log(f"{table}: corrupt rows = {bad}")
    show_snapshots(spark, table)

    if args.archive and args.write_mode == "append":
        archive_files(files, subdir)


def ingest_weblog(spark: SparkSession, args) -> None:
    subdir = "weblog"
    files = list_source_files(subdir, "*.json")
    if not files:
        return

    table = f"{NS_FQN}.weblog_raw"
    path = f"{LANDING}/{subdir}/"

    if args.json_mode == "raw_text":
        # 원문 한 줄을 문자열로 통째 보존. 스키마가 절대 흔들리지 않는 실무 패턴.
        # 구조 파싱은 Silver 단계에서 from_json 으로 수행한다.
        weblog = spark.read.text(path).withColumnRenamed("value", "_raw_json")
    else:
        schema = freeze_json_schema(spark, path, "weblog")
        weblog = (spark.read
                  .schema(schema)
                  .option("mode", "PERMISSIVE")
                  .option("columnNameOfCorruptRecord", CORRUPT_COL)
                  .json(path))

    write_bronze(spark,
                 add_ingest_meta(weblog),
                 table,
                 partition_by=[F.days("_ingested_at")],
                 write_mode=args.write_mode)

    show_snapshots(spark, table)

    if args.archive and args.write_mode == "append":
        archive_files(files, subdir)


def parse_args():
    p = argparse.ArgumentParser(description="File → Bronze ingestion")
    p.add_argument("--write-mode", choices=["append", "overwrite"], default="append",
                   help="append: 누적(기본) / overwrite: landing 이 항상 전체 스냅샷일 때")
    p.add_argument("--json-mode", choices=["frozen_schema", "raw_text"], default="frozen_schema",
                   help="frozen_schema: 스키마 1회 추론 후 고정 / raw_text: 원문 문자열 보존")
    p.add_argument("--archive", action="store_true",
                   help="수집 완료 파일을 archive/ 로 이동 (append 모드에서만 동작)")
    return p.parse_args()


def main():
    args = parse_args()

    # (5) 경로부터 검증하고 시작
    if not LANDING_DIR.is_dir():
        sys.exit(f"[FATAL] LANDING 경로가 없습니다: {LANDING_DIR}\n"
                 f"        스크립트 상단의 LANDING_DIR 을 실제 위치로 맞추세요.")
    log(f"LANDING = {LANDING}")
    log(f"write_mode={args.write_mode}, json_mode={args.json_mode}, archive={args.archive}")

    spark = SparkSession.builder.appName("ingest-files").getOrCreate()
    try:
        check_catalog(spark)      # 카탈로그 헬스체크
        ensure_namespace(spark)   # (2) 네임스페이스 보장
        ingest_product(spark, args)
        ingest_weblog(spark, args)
        log("ingestion done.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()