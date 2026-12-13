import os
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ============================================================
# PostgreSQL 접속 설정
# ============================================================

DB_USER = "postgres"
DB_PASSWORD = "1"
DB_HOST = "127.0.0.1"
DB_PORT = 5432

# ============================================================
# 데이터베이스 연결
# ============================================================

DATABASE_URL = os.environ.get("DATABASE_URL")
if DATABASE_URL:
    if DATABASE_URL.startswith("postgres://"):
        DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql+psycopg2://", 1)
    elif DATABASE_URL.startswith("postgresql://"):
        DATABASE_URL = DATABASE_URL.replace("postgresql://", "postgresql+psycopg2://", 1)
else:
    DATABASE_URL = URL.create(
        drivername="postgresql+psycopg2",
        username=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT,
    )

engine = create_engine(DATABASE_URL, pool_pre_ping=True, future=True)

# ============================================================
# KOSPI 테이블 저장
# ============================================================

def create_tb_kospi(df: pd.DataFrame, option: str = "replace") -> bool:
    """
    DataFrame을 PostgreSQL의 tb_kospi 테이블에 저장합니다.

    option="replace": 기존 테이블을 교체합니다.
    option="append": 기존 테이블에 데이터를 추가합니다.
    """

    if df is None or df.empty:
        print("저장할 KOSPI 데이터가 없습니다.")
        return False

    if option not in ("replace", "append"):
        raise ValueError("option은 'replace' 또는 'append'만 사용할 수 있습니다.")

    try:
        df.to_sql(
            name="tb_kospi",
            con=engine,
            if_exists=option,
            index=False,
            method="multi",
            chunksize=1000
        )

        with engine.begin() as conn:
            conn.execute(text('CREATE INDEX IF NOT EXISTS idx_kospi_code ON tb_kospi ("코드")'))

        print(f"PostgreSQL: tb_kospi 저장 완료 ({len(df):,}건)")
        return True

    except Exception as e:
        print(f"PostgreSQL tb_kospi 저장 오류: {e}")
        return False


# ============================================================
# KOSPI 전체 및 개별 종목 조회
# ============================================================

def select_tb_kospi(shcode=None):
    """전체 종목 또는 특정 종목을 조회합니다."""

    sql = 'SELECT * FROM tb_kospi'
    params = {}

    if shcode:
        sql += ' WHERE "코드" = :code'
        params["code"] = str(shcode).zfill(6)

    sql += ' ORDER BY "시가총액" DESC NULLS LAST, "코드"'

    try:
        with engine.connect() as conn:
            return conn.execute(text(sql), params).fetchall()

    except Exception as e:
        print(f"PostgreSQL tb_kospi 조회 오류: {e}")
        return []


# ============================================================
# 종목 코드 조회
# ============================================================

def select_tb_kospi_code():
    """tb_kospi의 종목 코드 목록을 시가총액 순으로 반환합니다."""

    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text('SELECT "코드" FROM tb_kospi ORDER BY "시가총액" DESC NULLS LAST, "코드"')
            ).fetchall()
            return [row[0] for row in rows]

    except Exception as e:
        print(f"PostgreSQL 종목 코드 조회 오류: {e}")
        return []


# ============================================================
# 종목 코드 및 종목명 조회
# ============================================================

def select_tb_kospi_name(shcode=None):
    """종목 코드와 종목명을 시가총액 순으로 반환합니다."""

    sql = 'SELECT "코드", "종목명" FROM tb_kospi'
    params = {}

    if shcode:
        sql += ' WHERE "코드" = :code'
        params["code"] = str(shcode).zfill(6)

    sql += ' ORDER BY "시가총액" DESC NULLS LAST, "코드"'

    try:
        with engine.connect() as conn:
            return conn.execute(text(sql), params).fetchall()

    except Exception as e:
        print(f"PostgreSQL 종목명 조회 오류: {e}")
        return []


# ============================================================
# 일봉 컬럼 정의
# ============================================================

ILBONG_COLUMNS = [
    "code", "date",
    "open", "high", "low", "close", "volume",
    "ma5", "ma20", "ma60", "ma120", "ema26",
    "rsi14", "macd", "macd9",
    "bol_u", "bol_l", "bol_size", "bol_dolpa",
    "ilmok_a", "ilmok_b", "ilmok_dolpa", "ilmok_yang",
    "개인", "외국인", "기관", "연기금", "사모펀드",
    "프로그램", "공매도수량", "공매도대금"
]


# ============================================================
# 일봉 테이블 생성
# ============================================================

def create_tb_ilbong(verbose: bool = False) -> bool:
    """전체 기술지표와 투자자 수급을 포함한 일봉 테이블을 생성합니다."""

    sql = """
        CREATE TABLE IF NOT EXISTS tb_ilbong (
            code VARCHAR(6) NOT NULL,
            date DATE NOT NULL,

            open BIGINT,
            high BIGINT,
            low BIGINT,
            close BIGINT,
            volume BIGINT,

            ma5 DOUBLE PRECISION,
            ma20 DOUBLE PRECISION,
            ma60 DOUBLE PRECISION,
            ma120 DOUBLE PRECISION,
            ema26 DOUBLE PRECISION,

            rsi14 DOUBLE PRECISION,
            macd DOUBLE PRECISION,
            macd9 DOUBLE PRECISION,

            bol_u DOUBLE PRECISION,
            bol_l DOUBLE PRECISION,
            bol_size VARCHAR(30),
            bol_dolpa VARCHAR(30),

            ilmok_a DOUBLE PRECISION,
            ilmok_b DOUBLE PRECISION,
            ilmok_dolpa VARCHAR(30),
            ilmok_yang VARCHAR(30),

            "개인" DOUBLE PRECISION,
            "외국인" DOUBLE PRECISION,
            "기관" DOUBLE PRECISION,
            "연기금" DOUBLE PRECISION,
            "사모펀드" DOUBLE PRECISION,
            "프로그램" DOUBLE PRECISION,

            "공매도수량" DOUBLE PRECISION,
            "공매도대금" DOUBLE PRECISION,

            PRIMARY KEY (code, date)
        )
    """

    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_ilbong_code ON tb_ilbong (code)"
            ))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_ilbong_date ON tb_ilbong (date)"
            ))

        if verbose:
            print("PostgreSQL: tb_ilbong 테이블 준비 완료")
        return True

    except Exception as e:
        print(f"PostgreSQL tb_ilbong 생성 오류: {e}")
        return False


# ============================================================
# 일봉 데이터 저장 및 갱신
# ============================================================

def insert_tb_ilbong(ilbong_list, verbose: bool = False) -> bool:
    """
    일봉 데이터를 저장합니다.

    DataFrame, dict, dict 목록을 지원합니다.
    누락된 기술지표 및 수급 데이터는 NULL로 저장합니다.
    같은 종목·날짜가 있으면 기존 데이터를 갱신합니다.
    """

    if ilbong_list is None:
        return False

    if isinstance(ilbong_list, pd.DataFrame):
        records = ilbong_list.to_dict("records")
    elif isinstance(ilbong_list, dict):
        records = [ilbong_list]
    else:
        records = list(ilbong_list)

    if not records:
        if verbose:
            print("저장할 일봉 데이터가 없습니다.")
        return False

    try:
        rows = []

        for item in records:
            row = {col: item.get(col) for col in ILBONG_COLUMNS}

            row["code"] = str(row["code"]).zfill(6)
            row["date"] = str(row["date"]).replace("-", "")

            if len(row["date"]) != 8 or not row["date"].isdigit():
                raise ValueError(f"잘못된 거래일: {row['date']}")

            row["date"] = (
                f"{row['date'][:4]}-{row['date'][4:6]}-{row['date'][6:8]}"
            )

            for col in (
                "open", "high", "low", "close", "volume"
            ):
                if row[col] is not None:
                    row[col] = int(row[col])

            rows.append(row)

        if not create_tb_ilbong(verbose=verbose):
            return False

        columns = ", ".join(
            f'"{col}"' if col in (
                "개인", "외국인", "기관", "연기금", "사모펀드",
                "프로그램", "공매도수량", "공매도대금"
            ) else col
            for col in ILBONG_COLUMNS
        )

        values = ", ".join(f":{col}" for col in ILBONG_COLUMNS)

        update_columns = [
            col for col in ILBONG_COLUMNS if col not in ("code", "date")
        ]

        updates = ", ".join(
            f'"{col}" = EXCLUDED."{col}"'
            if col in (
                "개인", "외국인", "기관", "연기금", "사모펀드",
                "프로그램", "공매도수량", "공매도대금"
            )
            else f'{col} = EXCLUDED.{col}'
            for col in update_columns
        )

        sql = text(f"""
            INSERT INTO tb_ilbong ({columns})
            VALUES ({values})
            ON CONFLICT (code, date)
            DO UPDATE SET {updates}
        """)

        with engine.begin() as conn:
            conn.execute(sql, rows)

        if verbose:
            print(f"PostgreSQL: tb_ilbong 저장 완료 ({len(rows):,}건)")
        return True

    except Exception as e:
        print(f"PostgreSQL tb_ilbong 저장 오류: {e}")
        return False


# ============================================================
# 일봉 데이터 조회
# ============================================================

def select_tb_ilbong(code, start_date=None, end_date=None):
    """종목별 일봉 데이터를 날짜 오름차순으로 조회합니다."""

    sql = "SELECT * FROM tb_ilbong WHERE code = :code"
    params = {"code": str(code).zfill(6)}

    if start_date:
        params["start_date"] = str(start_date).replace("-", "")
        sql += " AND date >= TO_DATE(:start_date, 'YYYYMMDD')"

    if end_date:
        params["end_date"] = str(end_date).replace("-", "")
        sql += " AND date <= TO_DATE(:end_date, 'YYYYMMDD')"

    sql += " ORDER BY date"

    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql), params).mappings().all()
            return [dict(row) for row in rows]

    except Exception as e:
        print(f"PostgreSQL tb_ilbong 조회 오류: {e}")
        return []


# ============================================================
# 일봉 종목 코드 조회
# ============================================================

def select_tb_ilbong_code():
    """일봉 데이터가 저장된 종목 코드 목록을 반환합니다."""

    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text("SELECT DISTINCT code FROM tb_ilbong ORDER BY code")
            ).fetchall()

            return [row[0] for row in rows]

    except Exception as e:
        print(f"PostgreSQL 일봉 종목 코드 조회 오류: {e}")
        return []


# ============================================================
# 일봉 최종 거래일 조회
# ============================================================

def select_tb_ilbong_last_date(code):
    """특정 종목의 마지막 거래일을 반환합니다."""

    try:
        with engine.connect() as conn:
            return conn.execute(
                text("SELECT MAX(date) FROM tb_ilbong WHERE code = :code"),
                {"code": str(code).zfill(6)}
            ).scalar()

    except Exception as e:
        print(f"PostgreSQL 최종 거래일 조회 오류: {e}")
        return None
    


























# 네이버 재무

def create_tb_naver_fin(verbose: bool = False) -> bool:
    """네이버/와이즈리포트 재무제표 테이블(tb_naver_fin)을 생성합니다."""
    sql = """
        CREATE TABLE IF NOT EXISTS tb_naver_fin (
            "코드" VARCHAR(6) NOT NULL,
            "구분" VARCHAR(10) NOT NULL,
            "기간" VARCHAR(20) NOT NULL,

            "매출" DOUBLE PRECISION,
            "영업이익" DOUBLE PRECISION,
            "당기순이익" DOUBLE PRECISION,
            "자산" DOUBLE PRECISION,
            "자본" DOUBLE PRECISION,
            "부채" DOUBLE PRECISION,

            "영업이익률" DOUBLE PRECISION,
            "부채비율" DOUBLE PRECISION,
            "영업현금흐름" DOUBLE PRECISION,
            "투자현금흐름" DOUBLE PRECISION,
            "재무현금흐름" DOUBLE PRECISION,
            "FCF" DOUBLE PRECISION,
            "CAPEX" DOUBLE PRECISION,
            "ROE" DOUBLE PRECISION,

            "EPS" DOUBLE PRECISION,
            "PER" DOUBLE PRECISION,
            "BPS" DOUBLE PRECISION,
            "PBR" DOUBLE PRECISION,
            "배당" DOUBLE PRECISION,
            "업종" VARCHAR(100),

            "매출QOQ" DOUBLE PRECISION,
            "영업이익QOQ" DOUBLE PRECISION,
            "자본QOQ" DOUBLE PRECISION,
            "EPSQOQ" DOUBLE PRECISION,

            PRIMARY KEY ("코드", "구분", "기간")
        )
    """
    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            conn.execute(text(
                'CREATE INDEX IF NOT EXISTS idx_naver_fin_code ON tb_naver_fin ("코드")'
            ))
        if verbose:
            print("PostgreSQL: tb_naver_fin 테이블 준비 완료")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_naver_fin 생성 오류: {e}")
        return False


def insert_naver_fin(dict_total, verbose: bool = False) -> bool:
    """분기 및 연도 재무 데이터를 tb_naver_fin에 저장/갱신합니다."""
    if not dict_total:
        return False

    code = str(dict_total["코드"]).zfill(6)
    sector = dict_total.get("업종")

    rows = []
    for gubun in ("분기", "연도"):
        period_map = dict_total.get(gubun) or {}
        for period, data in period_map.items():
            매출성장 = data.get("매출QOQ") if data.get("매출QOQ") is not None else data.get("매출YOY")
            영업이익성장 = data.get("영업이익QOQ") if data.get("영업이익QOQ") is not None else data.get("영업이익YOY")
            자본성장 = data.get("자본QOQ") if data.get("자본QOQ") is not None else data.get("자본YOY")
            EPS성장 = data.get("EPSQOQ") if data.get("EPSQOQ") is not None else data.get("EPSYOY")

            rows.append({
                "code": code,
                "gubun": gubun,
                "period": str(period),
                "sales": data.get("매출"),
                "op_profit": data.get("영업이익"),
                "net_profit": data.get("당기순이익"),
                "assets": data.get("자산"),
                "equity": data.get("자본"),
                "debt": data.get("부채"),
                "margin": data.get("영업이익률"),
                "debt_ratio": data.get("부채비율"),
                "ocf": data.get("영업현금흐름"),
                "icf": data.get("투자현금흐름"),
                "fcf_fin": data.get("재무현금흐름"),
                "fcf": data.get("FCF"),
                "capex": data.get("CAPEX"),
                "roe": data.get("ROE"),
                "eps": data.get("EPS"),
                "per": data.get("PER"),
                "bps": data.get("BPS"),
                "pbr": data.get("PBR"),
                "dividend": data.get("배당"),
                "sector": sector,
                "sales_qoq": 매출성장,
                "op_qoq": 영업이익성장,
                "eq_qoq": 자본성장,
                "eps_qoq": EPS성장,
            })

    if not rows:
        return False

    sql = text("""
        INSERT INTO tb_naver_fin (
            "코드", "구분", "기간",
            "매출", "영업이익", "당기순이익", "자산", "자본", "부채",
            "영업이익률", "부채비율", "영업현금흐름", "투자현금흐름",
            "재무현금흐름", "FCF", "CAPEX", "ROE",
            "EPS", "PER", "BPS", "PBR", "배당", "업종",
            "매출QOQ", "영업이익QOQ", "자본QOQ", "EPSQOQ"
        ) VALUES (
            :code, :gubun, :period,
            :sales, :op_profit, :net_profit, :assets, :equity, :debt,
            :margin, :debt_ratio, :ocf, :icf,
            :fcf_fin, :fcf, :capex, :roe,
            :eps, :per, :bps, :pbr, :dividend, :sector,
            :sales_qoq, :op_qoq, :eq_qoq, :eps_qoq
        )
        ON CONFLICT ("코드", "구분", "기간")
        DO UPDATE SET
            "매출" = EXCLUDED."매출",
            "영업이익" = EXCLUDED."영업이익",
            "당기순이익" = EXCLUDED."당기순이익",
            "자산" = EXCLUDED."자산",
            "자본" = EXCLUDED."자본",
            "부채" = EXCLUDED."부채",
            "영업이익률" = EXCLUDED."영업이익률",
            "부채비율" = EXCLUDED."부채비율",
            "영업현금흐름" = EXCLUDED."영업현금흐름",
            "투자현금흐름" = EXCLUDED."투자현금흐름",
            "재무현금흐름" = EXCLUDED."재무현금흐름",
            "FCF" = EXCLUDED."FCF",
            "CAPEX" = EXCLUDED."CAPEX",
            "ROE" = EXCLUDED."ROE",
            "EPS" = EXCLUDED."EPS",
            "PER" = EXCLUDED."PER",
            "BPS" = EXCLUDED."BPS",
            "PBR" = EXCLUDED."PBR",
            "배당" = EXCLUDED."배당",
            "업종" = EXCLUDED."업종",
            "매출QOQ" = EXCLUDED."매출QOQ",
            "영업이익QOQ" = EXCLUDED."영업이익QOQ",
            "자본QOQ" = EXCLUDED."자본QOQ",
            "EPSQOQ" = EXCLUDED."EPSQOQ"
    """)

    try:
        if not create_tb_naver_fin(verbose=verbose):
            return False
        with engine.begin() as conn:
            conn.execute(sql, rows)
        if verbose:
            print(f"PostgreSQL: tb_naver_fin 저장 완료 ({len(rows)}건)")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_naver_fin 저장 오류: {e}")
        return False






# 테마주

def create_tb_theme(verbose: bool = False) -> bool:
    """테마 및 편입 종목 테이블(tb_theme)과 인덱스를 생성합니다."""
    sql = """
        CREATE TABLE IF NOT EXISTS tb_theme (
            code VARCHAR(10) NOT NULL,
            name VARCHAR(100),
            theme VARCHAR(150) NOT NULL
        )
    """
    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_theme_code ON tb_theme (code)"
            ))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_theme_name ON tb_theme (theme)"
            ))
        if verbose:
            print("PostgreSQL: tb_theme 테이블 준비 완료")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_theme 생성 오류: {e}")
        return False


def insert_tb_theme(list_theme, verbose: bool = False) -> bool:
    """수집한 테마 데이터를 PostgreSQL tb_theme에 적재합니다."""
    if not list_theme:
        print("적재할 테마 데이터가 없습니다.")
        return False

    rows = []
    seen = set()
    for item in list_theme:
        code = str(item.get("code", "")).strip()
        if code.isdigit():
            code = code.zfill(6)
        name = str(item.get("name", "")).strip()
        theme = str(item.get("theme", "")).strip()
        if not code or not theme:
            continue

        key = (code, theme)
        if key in seen:
            continue
        seen.add(key)

        rows.append({
            "code": code,
            "name": name,
            "theme": theme,
        })

    if not rows:
        print("유효한 테마 데이터가 없습니다.")
        return False

    insert_sql = text("""
        INSERT INTO tb_theme (code, name, theme)
        VALUES (:code, :name, :theme)
    """)

    try:
        if not create_tb_theme(verbose=verbose):
            return False
        with engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE tb_theme"))
            conn.execute(insert_sql, rows)
        print(f"PostgreSQL: tb_theme {len(rows)}건 적재 완료!")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_theme 저장 오류: {e}")
        return False















# ============================================================
# 호가 테이블 생성 및 저장/조회
# ============================================================

def create_tb_hoga(verbose: bool = False) -> bool:
    """1~10차 매도/매수 호가 및 잔량 테이블(tb_hoga)을 생성합니다."""
    col_defs = ",\n            ".join(
        f"offer{i} BIGINT, offer_rem{i} BIGINT, bid{i} BIGINT, bid_rem{i} BIGINT"
        for i in range(1, 11)
    )
    sql = f"""
        CREATE TABLE IF NOT EXISTS tb_hoga (
            code VARCHAR(6) PRIMARY KEY,
            {col_defs},
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """
    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_hoga_updated_at ON tb_hoga (updated_at)"
            ))
        if verbose:
            print("PostgreSQL: tb_hoga 테이블 준비 완료")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_hoga 생성 오류: {e}")
        return False


def _normalize_hoga_row(code: str, data: dict) -> dict:
    c = str(code).zfill(6)
    row = {"code": c}
    for i in range(1, 11):
        for prefix in ("offer", "offer_rem", "bid", "bid_rem"):
            key = f"{prefix}{i}"
            val = data.get(key, 0)
            if val is None or val == "":
                row[key] = 0
            else:
                try:
                    row[key] = int(str(val).replace(",", "").strip())
                except (TypeError, ValueError):
                    row[key] = 0
    return row


def upsert_hoga(code, data: dict, verbose: bool = False) -> bool:
    """10단계 호가 데이터를 단건 저장/갱신합니다."""
    if not isinstance(data, dict) or not data:
        return False

    try:
        if not create_tb_hoga(verbose=verbose):
            return False

        row = _normalize_hoga_row(code, data)
        hoga_cols = []
        for i in range(1, 11):
            hoga_cols.extend([f"offer{i}", f"offer_rem{i}", f"bid{i}", f"bid_rem{i}"])

        insert_cols = ", ".join(["code"] + hoga_cols + ["updated_at"])
        insert_vals = ", ".join([":code"] + [f":{col}" for col in hoga_cols] + ["CURRENT_TIMESTAMP"])
        update_set = ", ".join([f"{col} = EXCLUDED.{col}" for col in hoga_cols] + ["updated_at = CURRENT_TIMESTAMP"])

        sql = text(f"""
            INSERT INTO tb_hoga ({insert_cols})
            VALUES ({insert_vals})
            ON CONFLICT (code)
            DO UPDATE SET {update_set}
        """)

        with engine.begin() as conn:
            conn.execute(sql, row)

        if verbose:
            print(f"PostgreSQL: tb_hoga 저장 완료 [{row['code']}]")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_hoga 단건 저장 오류: {e}")
        return False


def upsert_hoga_bulk(bulk_data, verbose: bool = False) -> bool:
    """10단계 호가 데이터를 일괄 저장/갱신합니다."""
    if not bulk_data:
        return False

    try:
        if not create_tb_hoga(verbose=verbose):
            return False

        rows = []
        for item in bulk_data:
            if not isinstance(item, dict):
                continue
            code = item.get("code") or item.get("shcode")
            if not code:
                continue
            rows.append(_normalize_hoga_row(code, item))

        if not rows:
            return False

        hoga_cols = []
        for i in range(1, 11):
            hoga_cols.extend([f"offer{i}", f"offer_rem{i}", f"bid{i}", f"bid_rem{i}"])

        insert_cols = ", ".join(["code"] + hoga_cols + ["updated_at"])
        insert_vals = ", ".join([":code"] + [f":{col}" for col in hoga_cols] + ["CURRENT_TIMESTAMP"])
        update_set = ", ".join([f"{col} = EXCLUDED.{col}" for col in hoga_cols] + ["updated_at = CURRENT_TIMESTAMP"])

        sql = text(f"""
            INSERT INTO tb_hoga ({insert_cols})
            VALUES ({insert_vals})
            ON CONFLICT (code)
            DO UPDATE SET {update_set}
        """)

        with engine.begin() as conn:
            conn.execute(sql, rows)

        if verbose:
            print(f"PostgreSQL: tb_hoga 일괄 저장 완료 ({len(rows):,}건)")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_hoga 일괄 저장 오류: {e}")
        return False


def select_hoga(code):
    """특정 종목의 호가 데이터를 딕셔너리로 조회합니다."""
    c = str(code).zfill(6)
    cols = ", ".join([f"offer{i}, offer_rem{i}, bid{i}, bid_rem{i}" for i in range(1, 11)])
    sql = text(f"""
        SELECT code, {cols}, updated_at
        FROM tb_hoga
        WHERE code = :code
    """)

    try:
        with engine.connect() as conn:
            row = conn.execute(sql, {"code": c}).mappings().first()
            return dict(row) if row else None
    except Exception as e:
        print(f"PostgreSQL tb_hoga 조회 오류 [{c}]: {e}")
        return None


def select_st_hoga(mode: str):
    """잔량 비율 조건(buy / sell / 그 외)에 맞는 종목 호가 목록을 조회합니다."""
    buy_condition = """
        bid_rem1 > 500 AND
        (bid_rem1 / 10.0) > offer_rem1 AND (bid_rem1 / 10.0) > offer_rem2 AND
        (bid_rem1 / 10.0) > offer_rem3 AND (bid_rem1 / 10.0) > offer_rem4 AND
        (bid_rem1 / 10.0) > offer_rem5 AND
        (bid_rem2 / 5.0) > offer_rem1 AND (bid_rem2 / 5.0) > offer_rem2 AND
        (bid_rem2 / 5.0) > offer_rem3 AND (bid_rem2 / 5.0) > offer_rem4 AND
        (bid_rem2 / 5.0) > offer_rem5
    """

    sell_condition = """
        offer_rem1 > 500 AND
        (offer_rem1 / 10.0) > bid_rem1 AND (offer_rem1 / 10.0) > bid_rem2 AND
        (offer_rem1 / 10.0) > bid_rem3 AND (offer_rem1 / 10.0) > bid_rem4 AND
        (offer_rem1 / 10.0) > bid_rem5 AND
        (offer_rem2 / 5.0) > bid_rem1 AND (offer_rem2 / 5.0) > bid_rem2 AND
        (offer_rem2 / 5.0) > bid_rem3 AND (offer_rem2 / 5.0) > bid_rem4 AND
        (offer_rem2 / 5.0) > bid_rem5
    """

    if mode == "buy":
        filter_sql = f"WHERE ({buy_condition})"
    elif mode == "sell":
        filter_sql = f"WHERE ({sell_condition})"
    else:
        filter_sql = f"WHERE NOT ({buy_condition}) AND NOT ({sell_condition})"

    all_rem_cols = [f"offer_rem{i}" for i in range(1, 11)] + [f"bid_rem{i}" for i in range(1, 11)]
    cols = ", ".join([f"offer{i}, offer_rem{i}, bid{i}, bid_rem{i}" for i in range(1, 11)])

    sql = text(f"""
        SELECT
            a.code,
            b."종목명" AS name,
            {cols},
            TO_CHAR(a.updated_at, 'HH24:MI:SS') AS updated_at,
            GREATEST({', '.join(all_rem_cols)}) AS max_rem
        FROM tb_hoga a
        INNER JOIN tb_kospi b ON a.code = b."코드"
        {filter_sql}
        ORDER BY max_rem DESC NULLS LAST, a.code
    """)

    try:
        with engine.connect() as conn:
            rows = conn.execute(sql).mappings().all()
            return [dict(r) for r in rows]
    except Exception as e:
        print(f"PostgreSQL select_st_hoga 조회 오류: {e}")
        return []
