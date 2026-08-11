import json, csv, random, datetime, pathlib
from faker import Faker

# Faker 테스트
def test_faker():
    # 한국어 데이터 생성 객체 초기화
    fake = Faker("ko_KR")

    # 가짜 데이터 생성 실행
    print(fake.name())          # 출력 예시: 김철수
    print(fake.address())       # 출력 예시: 경기도 성남시 분당구 판교로 123
    print(fake.email())         # 출력 예시: minsu92@gmail.com
    print(fake.phone_number())  # 출력 예시: 010-9876-5432
    print(fake.company())       # 출력 예시: (주)한국테크

# pathLib 테스트
def test_pathlib():
    base = pathlib.Path.home() / "lakehouse" / "landing"

    print(base)
    # Windows 환경 출력 예시: C:\Users\your_username\lakehouse\landing
    # Linux/Mac 환경 출력 예시: /home/your_username/lakehouse/landing
    print(type(base))
    # <class 'pathlib.WindowsPath'> 또는 <class 'pathlib.PosixPath'>

    # 현재 .py 파일의 부모 폴더 기준, 상위 폴더 내 lakehouse/landing 접근
    A = pathlib.Path(__file__).resolve().parent.parent
    target_dir = A.parent / "lakehouse" / "landing"
    
    # 폴더가 없으면 자동으로 생성
    target_dir.mkdir(parents=True, exist_ok=True)
    
    print("현재 파일 위치:", A)
    print("목적지 폴더 위치:", target_dir)

    base = pathlib.Path(__file__).resolve().parent.parent / "landing"
    print("base:", base)



# -------------------------------------------
def main():
    # Faker 테스트
    # init_oracle_thick()
    #test_faker()

    # pathLib 테스트
    test_pathlib()        


if __name__ == "__main__":
    main()