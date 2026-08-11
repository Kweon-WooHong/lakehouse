import os
import pathlib



# 경로 테스트
def test_path():
    # user home 기준으로 landing 폴더 경로를 생성
    LANDING = os.path.expanduser("~/lakehouse/landing")
    print(f"~ product: {LANDING}/product/")

    # 현재 .py 파일의 부모 폴더 기준
    product = pathlib.Path(__file__).resolve().parent.parent / "landing" / "product"
    print("\ product:", product)




# -------------------------------------------
def main():
    # 경로 테스트
    test_path()
  


if __name__ == "__main__":
    main()