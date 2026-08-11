"""
00_hello_iceberg.py
- Iceberg 테이블 생성, INSERT, SELECT, 메타데이터 조회
"""
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("hello-iceberg")
    #.config("spark.jars.packages",
    #        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.11.0,"
    #        "org.apache.iceberg:iceberg-aws-bundle:1.11.0")
    # spark.jars.packages 임시 디렉토리 삭제 오류 해결을 위해 삭제함.
    # 위의 2개 jar파일을 미리 "%SPARK_HOME%\jars" 디렉토리에 복사해 둠   
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "rest")
    .config("spark.sql.catalog.lake.uri", "http://localhost:19120/iceberg/main")
    .config("spark.sql.catalog.lake.warehouse", "warehouse")
    # 자격증명/엔드포인트는 Nessie가 내려주므로 fallback 용도로만 최소 유지
    # .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")  # iceberg-aws-bundle이 있으면 REST 카탈로그가 S3FileIO를 자동 선택
    .config("spark.sql.catalog.lake.s3.endpoint", "http://localhost:9000")
    .config("spark.sql.catalog.lake.s3.path-style-access", "true")
    .config("spark.sql.catalog.lake.s3.access-key-id", "admin")
    .config("spark.sql.catalog.lake.s3.secret-access-key", "admin12345")
    .config("spark.sql.catalog.lake.client.region", "us-east-1")  # docker-compose.yml > nessie...region 설정과 일치해야 함
    # Windows 로컬 모드 NPE(SPARK-53042) 완화
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.host", "localhost")
    .config("spark.local.dir", "C:\\workspace\\lakehouse\\.spark-tmp")  # 임시 디렉토리 위치 이동
    .getOrCreate())

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

spark.sql("""
CREATE TABLE IF NOT EXISTS lake.bronze.hello (
  id BIGINT, msg STRING, ts TIMESTAMP
) USING iceberg
PARTITIONED BY (days(ts))
""")

spark.sql("INSERT INTO lake.bronze.hello VALUES (1,'first commit', current_timestamp())")
spark.sql("SELECT * FROM lake.bronze.hello").show(truncate=False)

# Iceberg 메타데이터 테이블 = 학습 포인트
spark.sql("SELECT * FROM lake.bronze.hello.snapshots").show(truncate=False)
spark.sql("SELECT * FROM lake.bronze.hello.files").show(truncate=False)

spark.stop()