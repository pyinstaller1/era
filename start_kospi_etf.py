
import requests
import pandas as pd
import re
import time
from datetime import datetime

from db import create_tb_kospi


# ============================================================
# 설정
# ============================================================

API_URL = "https://stock.naver.com/api/domestic/market/stock/ranking"
PAGE_SIZE = 100

HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://stock.naver.com/"
}

TARGET_CODES = [
    "005930", "000660", "005935", "402340", "373220", "207940", "009150", "005380", "032830", "105560",
    "068270", "028260", "034730", "055550", "000270", "006400", "012450", "012330", "086790", "034020",
    "329180", "035420", "000810", "066570", "316140", "011200", "005490", "010120", "018260", "138040",
    "010130", "298040", "267260", "009540", "051910", "033780", "015760", "003670", "003550", "096770",
    "086280", "042660", "017670", "042700", "024110", "010140", "035720", "006800", "028050", "272210",
    "180640", "267250", "307950", "003490", "030200", "010950", "278470", "277810", "005830", "323410",
    "047810", "047050", "003230", "079550", "0126Z0", "259960", "005940", "064400", "443060", "000720",
    "000150", "090430", "071050", "078930", "352820", "011070", "021240", "161390", "064350", "000500",
    "016360", "326030", "006260", "032640", "039490", "128940", "000100", "007660", "005387", "009830",
    "000880", "029780", "271560", "047040", "377300", "088980", "241560", "175330", "108490", "000250",
    "353200", "138930", "001440", "036570", "062040", "012750", "004020", "001040", "008930", "192820",
    "022100", "454910", "002380", "051900", "267270", "018880", "028300", "034220", "039030", "036460",
    "011790", "310210", "000990", "161890", "005385", "088350", "010060", "001450", "009420", "111770",
    "066970", "035250", "302440", "085620", "028670", "097950", "052690", "103590", "004990", "017800",
    "437730", "031980", "006360", "026960", "457190", "145020", "031210", "251270", "011780", "139130",
    "007340", "058610", "383220", "004800", "053800", "282330", "004170", "010170", "020150", "030530",
    "319660", "095340", "005850", "023530", "002790", "489790", "003690", "082740", "005440", "001720",
    "004370", "319400", "450080", "263750", "089860", "011170", "279570", "009970", "000240", "181710",
    "139480", "014680", "131290", "018670", "140410", "030000", "281820", "218410", "257720", "204320",
    "375500", "178320", "336260", "007070", "007810", "081660", "068760", "112610", "483650", "020560",
    "080220", "069960", "005290", "000120", "084370", "294870", "098460", "462870", "078600", "051600",
    "087010", "001800", "395400", "006040", "023590", "440110", "103140", "439260", "032820", "950260",
    "323280", "073240", "043260", "067310", "006280", "347850", "008770", "280360", "214370", "011210",
    "001120", "036540", "001430", "071970", "347700", "007390", "012630", "415640", "290650", "192080",
    "328130", "007310", "229640", "060370", "300720", "000080", "003240", "089030", "001740", "005070",
    "083650", "298020", "039200", "000815", "232140", "0009K0", "069620", "00680K", "120110", "475150",
    "003540", "491000", "030190", "097230", "006120", "003090", "204270", "000210", "005300", "093370",
    "100790", "330590", "356860", "003530", "950160", "032500", "322000", "001820", "192400", "009155",
    "099320", "160190", "065350", "066575", "090710", "009450", "420770", "361610", "079160", "089970",
    "034230", "127120", "121600", "030610", "185750", "051915", "295310", "093320", "356680", "000400"
]

EXCLUDE_NAMES = ["KOSEF"]
EXCLUDE_CODES = ["0005G0"]


# ============================================================
# 국내 상장 ETF 목록
# ============================================================

ETF_ITEMS = [
    ("069500", "KODEX 200"),
    ("122630", "KODEX 레버리지"),
    ("133690", "TIGER 미국나스닥100"),
    ("160580", "TIGER 구리실물"),
    ("0172V0", "1Q 은액티브"),
    ("411060", "ACE KRX금현물"),
    ("114800", "KODEX 인버스"),
    ("252670", "KODEX 200선물인버스2X"),
    ("261220", "KODEX WTI원유선물(H)"),
    ("271050", "KODEX WTI원유선물인버스(H)")
]


# ============================================================
# 공통 함수
# ============================================================

def now_time():
    return datetime.now().strftime("%H:%M:%S")


def to_number(value):
    if value is None or pd.isna(value):
        return None

    try:
        return float(str(value).replace(",", "").replace("%", ""))
    except (ValueError, TypeError):
        return None


def normalize_code(value):
    code = str(value).strip().replace(".0", "")
    return code.zfill(6) if code.isdigit() else code


# ============================================================
# 네이버 증권 종목 수집
# ============================================================

def execute_crawler():

    all_items = []
    total_count = 0

    print(f"네이버 증권 수집 시작 [{now_time()}]")

    with requests.Session() as session:

        session.headers.update(HEADERS)

        for index in range(0, 5):

            response = session.get(
                API_URL,
                params={
                    "exchangeType": "krx",
                    "index": index,
                    "size": PAGE_SIZE,
                    "listingType": "marketCapDesc"
                },
                timeout=30
            )

            response.raise_for_status()

            data = response.json()
            items = data.get("items", [])

            if index == 0:
                total_count = int(data.get("totalCount", 0))

            if not items:
                break

            all_items.extend(items)

            print(
                f"페이지 {index + 1} / 수집 {len(all_items):,}개 / 전체 {total_count:,}개",
                end="\r",
                flush=True
            )

            if not data.get("hasNext", False):
                break

            time.sleep(0.1)

    print()
    print(f"수집 완료: {len(all_items):,}개")

    if not all_items:
        raise RuntimeError("수집된 종목이 없습니다.")

    return pd.json_normalize(all_items, sep="_")


# ============================================================
# 종목 데이터 가공 및 저장
# ============================================================

def set_kospi():

    df = execute_crawler()

    # API 컬럼명 : 최종 컬럼명
    columns = {
        "itemCode": "코드",
        "itemName": "종목명",
        "marketType": "시장",
        "krx_currentPrice": "현재가",
        "krx_changeRate": "등락률",
        "krx_marketCap": "시가총액",
        "sales": "매출",
        "operatingProfit": "영업이익",
        "netIncome": "당기순이익",
        "eps": "주당순이익",
        "dividendAmount": "배당금",
        "foreignHoldRatio": "외국인",
        "per": "PER",
        "roe": "ROE"
    }

    missing = [col for col in columns if col not in df.columns]

    if missing:
        raise RuntimeError(f"API 컬럼 누락: {missing}")

    df = df[list(columns)].rename(columns=columns)

    # 시장명 변환
    df["시장"] = df["시장"].map({
        "KOSPI": "코스피",
        "KOSDAQ": "코스닥"
    })

    df = df[df["시장"].isin(["코스피", "코스닥"])].copy()

    # 종목코드 정규화
    df["코드"] = df["코드"].map(normalize_code)

    # 종목명 결측 및 중복 제거
    df = df.dropna(subset=["종목명"])
    df = df.drop_duplicates(subset=["코드"], keep="first")

    # ETF / ETN / 스팩 제외
    pattern = "|".join(re.escape(x) for x in EXCLUDE_NAMES)

    df = df[
        ~df["종목명"].astype(str).str.contains(
            pattern,
            case=False,
            na=False
        )
    ]

    df = df[~df["코드"].isin(EXCLUDE_CODES)].copy()

    # 지정 종목만 처리
    if TARGET_CODES is not None:
        target_codes = [normalize_code(code) for code in TARGET_CODES]
        df = df[df["코드"].isin(target_codes)].copy()

    # 숫자형 변환
    numeric_columns = [
        "현재가", "등락률", "시가총액", "매출", "영업이익",
        "당기순이익", "주당순이익", "배당금", "외국인", "PER", "ROE"
    ]

    df[numeric_columns] = df[numeric_columns].apply(
        lambda col: col.map(to_number)
    )

    # 원 단위 -> 억 원 단위
    amount_columns = [
        "시가총액", "매출", "영업이익", "당기순이익"
    ]

    df[amount_columns] = df[amount_columns] / 100000000

    # 코스피 먼저, 코스닥 다음
    df["시장순서"] = df["시장"].map({
        "코스피": 1,
        "코스닥": 2
    })

    df = df.sort_values(
        ["시장순서", "시가총액"],
        ascending=[True, False],
        na_position="last"
    )

    # 시장별 시가총액 순위
    df["순위"] = df.groupby("시장").cumcount() + 1

    # 기업 데이터 최종 컬럼
    final_columns = [
        "코드", "종목명", "현재가", "등락률", "시가총액",
        "매출", "영업이익", "당기순이익", "주당순이익",
        "배당금", "외국인", "PER", "ROE", "시장", "순위"
    ]

    df = df[final_columns].reset_index(drop=True)

    # 기업 데이터 검증
    if df.empty:
        raise RuntimeError("조건에 맞는 기업 종목이 없습니다.")

    if df["시가총액"].isna().all():
        raise RuntimeError("기업 시가총액 데이터가 모두 비어 있습니다.")

    # ETF DataFrame
    etf_df = pd.DataFrame(
        [
            {
                "코드": code,
                "종목명": name,
                "시장": "ETF"
            }
            for code, name in ETF_ITEMS
        ]
    )

    # 기업 수집 결과에 ETF 코드가 포함되더라도 중복 방지
    df = df[~df["코드"].isin(etf_df["코드"])].copy()

    # 기업 데이터 뒤에 ETF 추가
    # ETF에 없는 나머지 컬럼은 자동으로 결측값 처리
    result = pd.concat(
        [
            df,
            etf_df[["코드", "종목명", "시장"]]
        ],
        ignore_index=True
    )

    # 순위는 정수형 nullable 타입으로 유지
    result["순위"] = result["순위"].astype("Int64")

    print(f"기업 종목: {len(df):,}개")
    print(f"ETF 종목: {len(etf_df):,}개")
    print(f"전체 저장: {len(result):,}개")

    # 엑셀 저장
    result.to_excel("Kospi.xlsx", index=False)

    # PostgreSQL 저장
    if not create_tb_kospi(result):
        raise RuntimeError("DB 저장 실패")

    return result["종목명"].tolist()


# ============================================================
# 실행
# ============================================================

if __name__ == "__main__":
    set_kospi()
