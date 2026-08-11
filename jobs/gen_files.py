import json, csv, random, datetime, pathlib
from faker import Faker

fake = Faker("ko_KR")
#base = pathlib.Path.home() / "lakehouse" / "landing"
base = pathlib.Path(__file__).resolve().parent.parent / "landing"
today = datetime.date.today().isoformat()

# 1) CSV: 상품 마스터
(base / "product").mkdir(parents=True, exist_ok=True)
with open(base / "product" / f"product_{today}.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["product_id", "name", "category", "price", "reg_date"])
    for i in range(1, 301):
        w.writerow([i, fake.word(), random.choice(["가전","패션","식품","도서"]),
                    random.randint(1000, 300000), fake.date_this_year()])

# 2) JSON Lines: 웹 로그 (중첩 구조 → Silver 평탄화 실습용)
(base / "weblog").mkdir(parents=True, exist_ok=True)
with open(base / "weblog" / f"weblog_{today}.json", "w", encoding="utf-8") as f:
    for _ in range(2000):
        rec = {
            "event_id": fake.uuid4(),
            "ts": fake.iso8601(),
            "user": {"id": random.randint(1, 500), "agent": fake.user_agent()},
            "page": {"url": fake.uri_path(), "referrer": fake.uri()},
            "geo": {"country": "KR", "city": fake.city()},
        }
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")

print("생성 완료:", base)