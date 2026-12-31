import os
import math
import json
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

DB_USER = "postgres"
DB_PASSWORD = "1"
DB_HOST = "127.0.0.1"
DB_PORT = 5432
DB_NAME = "db_ls"


DATABASE_URL = os.environ.get("DATABASE_URL") # 렌더는 Neon DB

if not DATABASE_URL:
    if 1==0: # PC에서 0이면 로컬 DB, 1이면 Neon DB
        DATABASE_URL = 'postgresql://neondb_owner:npg_9FPhOq8tUscR@ep-fancy-dream-bfqzzcju-pooler.c-5.us-west-2.aws.neon.tech/neondb?sslmode=require&channel_binding=require'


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
        database=DB_NAME,
    )


engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=False,
    pool_recycle=1800,
    pool_size=5,
    max_overflow=10,
    pool_timeout=30,
    future=True,
)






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
def select_tb_ilbong(code, start_date=None, end_date=None, limit=None):
    """종목별 일봉 데이터 조회."""

    c = str(code).zfill(6)
    params = {"code": c}
    where_clauses = ["code = :code"]

    if start_date:
        params["start_date"] = str(start_date).replace("-", "")
        where_clauses.append("date >= TO_DATE(:start_date, 'YYYYMMDD')")

    if end_date:
        params["end_date"] = str(end_date).replace("-", "")
        where_clauses.append("date <= TO_DATE(:end_date, 'YYYYMMDD')")

    where_sql = " AND ".join(where_clauses)

    if limit is not None and int(limit) > 0:
        params["limit"] = int(limit)
        sql = f"""
            SELECT *
            FROM (
                SELECT *
                FROM tb_ilbong
                WHERE {where_sql}
                ORDER BY date DESC
                LIMIT :limit
            ) sub
            ORDER BY date ASC
        """
    else:
        sql = f"""
            SELECT *
            FROM tb_ilbong
            WHERE {where_sql}
            ORDER BY date ASC
        """

    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql), params).mappings().all()

        cleaned_rows = []

        for row in rows:
            item = {}
            for k, v in dict(row).items():
                if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                    item[k] = None
                else:
                    item[k] = v
            cleaned_rows.append(item)

        return cleaned_rows

    except Exception as e:
        print(f"PostgreSQL tb_ilbong 조회 오류: {e}", flush=True)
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




# 코스피지수


JISU_COLUMNS = list(ILBONG_COLUMNS)

JISU_QUOTED_COLS = {
    "개인", "외국인", "기관", "연기금", "사모펀드",
    "프로그램", "공매도수량", "공매도대금",
}

JISU_NUM_COLS = {
    "open", "high", "low", "close", "volume",
    "ma5", "ma20", "ma60", "ma120", "ema26",
    "rsi14", "macd", "macd9",
    "bol_u", "bol_l",
    "ilmok_a", "ilmok_b",
    *JISU_QUOTED_COLS,
}


def _quote_jisu_col(col: str) -> str:
    return f'"{col}"' if col in JISU_QUOTED_COLS else col


def create_tb_jisu(verbose: bool = False) -> bool:
    sql = """
        CREATE TABLE IF NOT EXISTS tb_jisu (
            code VARCHAR(20) NOT NULL,
            date DATE NOT NULL,

            open DOUBLE PRECISION,
            high DOUBLE PRECISION,
            low DOUBLE PRECISION,
            close DOUBLE PRECISION,
            volume DOUBLE PRECISION,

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
            # 기존 tb_jisu 테이블에도 신규 컬럼을 반영합니다.
            conn.execute(text('ALTER TABLE tb_jisu ADD COLUMN IF NOT EXISTS "프로그램" DOUBLE PRECISION'))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_jisu_code_date ON tb_jisu (code, date)"))
        if verbose:
            print("PostgreSQL: tb_jisu 테이블 준비 완료")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_jisu 생성 오류: {e}")
        return False


def insert_tb_jisu(jisu_data, verbose: bool = False) -> bool:
    if jisu_data is None:
        return False
    df = jisu_data.copy() if isinstance(jisu_data, pd.DataFrame) else pd.DataFrame(jisu_data)
    if df.empty:
        return False

    df = df.astype(object).where(pd.notnull(df), None)
    rows = []
    for item in df.to_dict("records"):
        row = {col: item.get(col) for col in JISU_COLUMNS}
        row["code"] = str(row["code"]).strip()
        d = str(row["date"]).replace("-", "")[:8]
        if len(d) != 8 or not d.isdigit():
            raise ValueError(f"잘못된 거래일: {row['date']}")
        row["date"] = f"{d[:4]}-{d[4:6]}-{d[6:8]}"

        for col in JISU_NUM_COLS:
            val = row[col]
            if val is None or (isinstance(val, str) and val.strip() == ""):
                row[col] = None
            else:
                f = float(str(val).replace(",", "").strip())
                row[col] = None if (math.isnan(f) or math.isinf(f)) else f
        rows.append(row)

    cols = ", ".join(_quote_jisu_col(col) for col in JISU_COLUMNS)
    vals = ", ".join(f":{col}" for col in JISU_COLUMNS)
    updates = ", ".join(
        f"{_quote_jisu_col(col)} = EXCLUDED.{_quote_jisu_col(col)}"
        for col in JISU_COLUMNS
        if col not in ("code", "date")
    )
    sql = text(f"""
        INSERT INTO tb_jisu ({cols})
        VALUES ({vals})
        ON CONFLICT (code, date) DO UPDATE SET {updates}
    """)

    try:
        if not create_tb_jisu(verbose=verbose):
            return False
        with engine.begin() as conn:
            conn.execute(sql, rows)
        if verbose:
            print(f"PostgreSQL: tb_jisu 저장 완료 ({len(rows):,}건)")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_jisu 저장 오류: {e}")
        return False



def select_tb_jisu(code=None, start_date=None, end_date=None, limit=None):
    """tb_jisu 시계열을 조회합니다. limit 지정 시 코드별이 아닌 전체 최근 N행 기준입니다."""
    params = {}
    where_clauses = []

    if code:
        params["code"] = str(code).strip()
        where_clauses.append("code = :code")

    if start_date:
        d_start = str(start_date).replace("-", "")[:8]
        if len(d_start) == 8 and d_start.isdigit():
            params["start_date"] = f"{d_start[:4]}-{d_start[4:6]}-{d_start[6:8]}"
            where_clauses.append("date >= CAST(:start_date AS DATE)")

    if end_date:
        d_end = str(end_date).replace("-", "")[:8]
        if len(d_end) == 8 and d_end.isdigit():
            params["end_date"] = f"{d_end[:4]}-{d_end[4:6]}-{d_end[6:8]}"
            where_clauses.append("date <= CAST(:end_date AS DATE)")

    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

    if limit is not None and int(limit) > 0:
        params["limit"] = int(limit)
        sql = f"""
            SELECT *
            FROM (
                SELECT *
                FROM tb_jisu
                {where_sql}
                ORDER BY date DESC, code ASC
                LIMIT :limit
            ) sub
            ORDER BY date ASC, code ASC
        """
    else:
        sql = f"""
            SELECT *
            FROM tb_jisu
            {where_sql}
            ORDER BY code ASC, date ASC
        """

    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql), params).mappings().all()
            cleaned = []
            for r in rows:
                item = {}
                for k, v in dict(r).items():
                    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                        item[k] = None
                    else:
                        item[k] = v
                cleaned.append(item)
            return cleaned
    except Exception as e:
        print(f"PostgreSQL tb_jisu 조회 오류: {e}")
        return []








# 매크로 경제 지표

# ============================================================
# 매크로 테이블 생성 / 저장 / 조회
# ============================================================

MACRO_COLUMNS = ["code", "date", "close"]


def create_tb_macro(verbose: bool = False) -> bool:
    """글로벌 매크로 시계열 테이블(tb_macro)을 생성합니다."""
    sql = """
        CREATE TABLE IF NOT EXISTS tb_macro (
            code VARCHAR(32) NOT NULL,
            date DATE NOT NULL,
            close DOUBLE PRECISION NOT NULL,
            PRIMARY KEY (code, date)
        )
    """
    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_macro_code ON tb_macro (code)"
            ))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS idx_macro_date ON tb_macro (date)"
            ))
        if verbose:
            print("PostgreSQL: tb_macro 테이블 준비 완료")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_macro 생성 오류: {e}")
        return False


def insert_tb_macro(macro_data, verbose: bool = False) -> bool:
    """
    매크로 데이터를 저장/갱신합니다.
    DataFrame, dict, dict 목록을 지원하며 (code, date, close) 3칼럼 기준으로 UPSERT합니다.
    """
    if macro_data is None:
        return False

    if isinstance(macro_data, pd.DataFrame):
        records = macro_data.to_dict("records")
    elif isinstance(macro_data, dict):
        records = [macro_data]
    else:
        records = list(macro_data)

    if not records:
        if verbose:
            print("저장할 매크로 데이터가 없습니다.")
        return False

    try:
        rows = []
        for item in records:
            code = str(item.get("code") or "").strip()
            if not code:
                continue

            d = str(item.get("date") or "").replace("-", "")[:8]
            if len(d) != 8 or not d.isdigit():
                raise ValueError(f"잘못된 매크로 일자: {item.get('date')}")
            date_str = f"{d[:4]}-{d[4:6]}-{d[6:8]}"

            raw_close = item.get("close")
            if raw_close is None or (isinstance(raw_close, str) and raw_close.strip() == ""):
                continue
            close_val = float(str(raw_close).replace(",", "").strip())
            if math.isnan(close_val) or math.isinf(close_val):
                continue

            rows.append({
                "code": code,
                "date": date_str,
                "close": close_val,
            })

        if not rows:
            if verbose:
                print("유효한 매크로 데이터가 없습니다.")
            return False

        if not create_tb_macro(verbose=verbose):
            return False

        sql = text("""
            INSERT INTO tb_macro (code, date, close)
            VALUES (:code, :date, :close)
            ON CONFLICT (code, date)
            DO UPDATE SET close = EXCLUDED.close
        """)

        with engine.begin() as conn:
            conn.execute(sql, rows)

        if verbose:
            print(f"PostgreSQL: tb_macro 저장 완료 ({len(rows):,}건)")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_macro 저장 오류: {e}")
        return False


def select_tb_macro(code=None, start_date=None, end_date=None, limit=None):
    """
    tb_macro 데이터를 조회합니다.
    - code 지정 시 해당 코드만 조회
    - limit 지정 시 코드별이 아닌 전체 최근 N행 제한이 필요하면 별도 쿼리로 분리 권장
    """
    params = {}
    where_clauses = []

    if code:
        params["code"] = str(code).strip()
        where_clauses.append("code = :code")

    if start_date:
        d_start = str(start_date).replace("-", "")[:8]
        params["start_date"] = f"{d_start[:4]}-{d_start[4:6]}-{d_start[6:8]}"
        where_clauses.append("date >= CAST(:start_date AS DATE)")

    if end_date:
        d_end = str(end_date).replace("-", "")[:8]
        params["end_date"] = f"{d_end[:4]}-{d_end[4:6]}-{d_end[6:8]}"
        where_clauses.append("date <= CAST(:end_date AS DATE)")

    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

    if limit is not None and int(limit) > 0:
        params["limit"] = int(limit)
        sql = f"""
            SELECT *
            FROM (
                SELECT code, date, close
                FROM tb_macro
                {where_sql}
                ORDER BY date DESC, code ASC
                LIMIT :limit
            ) sub
            ORDER BY date ASC, code ASC
        """
    else:
        sql = f"""
            SELECT code, date, close
            FROM tb_macro
            {where_sql}
            ORDER BY code ASC, date ASC
        """

    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql), params).mappings().all()
            cleaned = []
            for r in rows:
                item = dict(r)
                val = item.get("close")
                if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
                    item["close"] = None
                cleaned.append(item)
            return cleaned
    except Exception as e:
        print(f"PostgreSQL tb_macro 조회 오류: {e}")
        return []


def select_tb_macro_last_date(code: str):
    """특정 매크로 코드의 마지막 일자를 반환합니다."""
    try:
        with engine.connect() as conn:
            return conn.execute(
                text("SELECT MAX(date) FROM tb_macro WHERE code = :code"),
                {"code": str(code).strip()},
            ).scalar()
    except Exception as e:
        print(f"PostgreSQL tb_macro 최종 일자 조회 오류: {e}")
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

            "매출YOY" DOUBLE PRECISION,
            "영업이익YOY" DOUBLE PRECISION,
            "자본YOY" DOUBLE PRECISION,
            "EPSYOY" DOUBLE PRECISION,

            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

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
    updated_at = dict_total.get("updated_at")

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
                "sales_yoy": data.get("매출YOY"),
                "op_yoy": data.get("영업이익YOY"),
                "eq_yoy": data.get("자본YOY"),
                "eps_yoy": data.get("EPSYOY"),
                "updated_at": updated_at,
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
            "매출QOQ", "영업이익QOQ", "자본QOQ", "EPSQOQ",
            "매출YOY", "영업이익YOY", "자본YOY", "EPSYOY",
            updated_at
        ) VALUES (
            :code, :gubun, :period,
            :sales, :op_profit, :net_profit, :assets, :equity, :debt,
            :margin, :debt_ratio, :ocf, :icf,
            :fcf_fin, :fcf, :capex, :roe,
            :eps, :per, :bps, :pbr, :dividend, :sector,
            :sales_qoq, :op_qoq, :eq_qoq, :eps_qoq,
            :sales_yoy, :op_yoy, :eq_yoy, :eps_yoy,
            COALESCE(CAST(:updated_at AS TIMESTAMP), CURRENT_TIMESTAMP)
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
            "EPSQOQ" = EXCLUDED."EPSQOQ",
            "매출YOY" = EXCLUDED."매출YOY",
            "영업이익YOY" = EXCLUDED."영업이익YOY",
            "자본YOY" = EXCLUDED."자본YOY",
            "EPSYOY" = EXCLUDED."EPSYOY",
            updated_at = EXCLUDED.updated_at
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

def select_naver_fin(code):
    """종목별 재무제표 조회."""
    c = str(code).zfill(6)

    sql = text("""
        SELECT
            a."코드", a."구분", a."기간",
            a."매출", a."영업이익", a."당기순이익",
            a."자산", a."자본", a."부채",
            a."영업이익률", a."부채비율",
            a."영업현금흐름", a."투자현금흐름",
            a."재무현금흐름", a."FCF", a."CAPEX",
            a."ROE", a."EPS", a."PER", a."BPS",
            a."PBR", a."배당", a."업종",
            b."시가총액",
            a."매출QOQ", a."영업이익QOQ",
            a."자본QOQ", a."EPSQOQ",
            a."매출YOY", a."영업이익YOY",
            a."자본YOY", a."EPSYOY",
            a.updated_at
        FROM tb_naver_fin a
        LEFT JOIN tb_kospi b
            ON a."코드" = b."코드"
        WHERE a."코드" = :code
        ORDER BY a."구분" DESC, a."기간" ASC
    """)

    try:
        with engine.connect() as conn:
            result = conn.execute(sql, {"code": c})
            rows = result.fetchall()

            df = pd.DataFrame(rows, columns=result.keys())
            df = df.where(pd.notnull(df), None)

        return df

    except Exception as e:
        print(
            f"PostgreSQL tb_naver_fin 조회 오류 [{c}]: {e}",
            flush=True
        )
        return pd.DataFrame()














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


def delete_tb_hoga(code=None, verbose: bool = False) -> bool:
    """tb_hoga 데이터를 삭제합니다. code 지정 시 해당 종목만, 미지정 시 전체 데이터를 삭제합니다."""
    try:
        with engine.begin() as conn:
            if code is None:
                result = conn.execute(text("DELETE FROM tb_hoga"))
            else:
                result = conn.execute(
                    text("DELETE FROM tb_hoga WHERE code = :code"),
                    {"code": str(code).zfill(6)},
                )

        if verbose:
            target = "전체" if code is None else str(code).zfill(6)
            print(f"PostgreSQL: tb_hoga 삭제 완료 [{target}] ({result.rowcount}건)")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_hoga 삭제 오류: {e}")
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
            TO_CHAR(a.updated_at, 'MM-DD') || '(' ||
                CASE EXTRACT(DOW FROM a.updated_at)
                    WHEN 0 THEN '일'
                    WHEN 1 THEN '월'
                    WHEN 2 THEN '화'
                    WHEN 3 THEN '수'
                    WHEN 4 THEN '목'
                    WHEN 5 THEN '금'
                    WHEN 6 THEN '토'
                END || ') ' || TO_CHAR(a.updated_at, 'HH24:MI') AS updated_at,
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


# 관심 종목

def create_tb_gwansim():
    sql_group = text("""
        CREATE TABLE IF NOT EXISTS tb_gwansim_group (
            group_id SERIAL PRIMARY KEY,
            group_name VARCHAR(100) NOT NULL,
            order_no INTEGER NOT NULL DEFAULT 0,
            reg_date TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
    """)

    sql_stock = text("""
        CREATE TABLE IF NOT EXISTS tb_gwansim_stock (
            group_id INTEGER NOT NULL REFERENCES tb_gwansim_group(group_id) ON DELETE CASCADE,
            shcode VARCHAR(20) NOT NULL,
            order_no INTEGER NOT NULL DEFAULT 0,
            reg_date TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (group_id, shcode)
        );
    """)

    sql_idx = text("""
        CREATE INDEX IF NOT EXISTS idx_gwansim_stock_group
        ON tb_gwansim_stock (group_id);
    """)

    try:
        with engine.begin() as conn:
            conn.execute(sql_group)
            conn.execute(sql_stock)
            conn.execute(sql_idx)
        print("✅ 관심 종목 시스템 테이블 및 인덱스 생성 완료!")
        return True
    except Exception as e:
        print(f"❌ 테이블 생성 중 오류 발생: {e}")
        return False


def select_tb_gwansim_group():
    sql = text("""
        SELECT group_id, group_name, order_no, reg_date
        FROM tb_gwansim_group
        ORDER BY order_no ASC, group_id ASC
    """)
    try:
        with engine.connect() as conn:
            return conn.execute(sql).fetchall()
    except Exception as e:
        print(f"관심그룹 조회 중 오류 발생: {e}")
        return []


def insert_tb_gwansim_group(group_name):
    sql = text("""
        INSERT INTO tb_gwansim_group (group_name, order_no, reg_date)
        VALUES (
            :group_name,
            COALESCE((SELECT MAX(order_no) FROM tb_gwansim_group), 0) + 1,
            CURRENT_TIMESTAMP
        )
        RETURNING group_id
    """)
    with engine.begin() as conn:
        return conn.execute(sql, {"group_name": str(group_name).strip()}).scalar()


def update_gwansim_group_order(group_id_list):
    try:
        with engine.begin() as conn:
            for index, g_id in enumerate(group_id_list):
                conn.execute(
                    text("""
                        UPDATE tb_gwansim_group
                        SET order_no = :order_no
                        WHERE group_id = :group_id
                    """),
                    {"order_no": index + 1, "group_id": int(g_id)},
                )
        return True
    except Exception as e:
        print(f"그룹 DB 순서 업데이트 중 오류 발생: {e}")
        return False


def delete_gwansim_group(group_id):
    try:
        gid = int(group_id)
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM tb_gwansim_stock WHERE group_id = :gid"), {"gid": gid})
            conn.execute(text("DELETE FROM tb_gwansim_group WHERE group_id = :gid"), {"gid": gid})
        return True
    except Exception as e:
        print(f"그룹 삭제 중 DB 오류 발생: {e}")
        return False


def insert_tb_gwansim_stock(group_id, shcode):
    try:
        gid = int(group_id)
        code = str(shcode).strip()
        with engine.begin() as conn:
            exists = conn.execute(
                text("""
                    SELECT 1
                    FROM tb_gwansim_stock
                    WHERE group_id = :group_id AND shcode = :shcode
                """),
                {"group_id": gid, "shcode": code},
            ).scalar()
            if exists:
                print(f"DEBUG: 이미 등록된 종목입니다. (Group: {group_id}, Code: {shcode})")
                return False

            next_no = (
                conn.execute(
                    text("""
                        SELECT COALESCE(MAX(order_no), 0) + 1
                        FROM tb_gwansim_stock
                        WHERE group_id = :group_id
                    """),
                    {"group_id": gid},
                ).scalar()
                or 1
            )

            conn.execute(
                text("""
                    INSERT INTO tb_gwansim_stock (group_id, shcode, order_no, reg_date)
                    VALUES (:group_id, :shcode, :order_no, CURRENT_TIMESTAMP)
                """),
                {"group_id": gid, "shcode": code, "order_no": int(next_no)},
            )
            print(f"DEBUG: 그룹({gid})에 종목({code}) 추가 완료 (순번: {next_no})")
            return True
    except Exception as e:
        print(f"ERROR: insert_tb_gwansim_stock 오류: {e}")
        return False


def delete_tb_gwansim_stock(group_id, shcode):
    sql = text("""
        DELETE FROM tb_gwansim_stock
        WHERE group_id = :group_id AND shcode = :shcode
    """)
    try:
        with engine.begin() as conn:
            conn.execute(sql, {"group_id": int(group_id), "shcode": str(shcode).strip()})
        return True
    except Exception as e:
        print(f"ERROR: delete_tb_gwansim_stock 오류: {e}")
        return False


def update_gwansim_stock_order(group_id, shcode_list):
    try:
        gid = int(group_id)
        with engine.begin() as conn:
            for index, shcode in enumerate(shcode_list):
                conn.execute(
                    text("""
                        UPDATE tb_gwansim_stock
                        SET order_no = :order_no
                        WHERE group_id = :group_id AND shcode = :shcode
                    """),
                    {"order_no": index + 1, "group_id": gid, "shcode": str(shcode).strip()},
                )
        return True
    except Exception as e:
        print(f"DB 순서 업데이트 중 오류 발생: {e}")
        return False


def insert_tb_gwansim_group_st(group_name, codes):
    new_id = insert_tb_gwansim_group(group_name)
    for code in codes or []:
        if code:
            insert_tb_gwansim_stock(new_id, code)
    return new_id


def select_tb_gwansim_stock(group_id):
    sql = text("""
        SELECT
            k."코드",
            k."종목명",
            k."현재가",
            k."등락률",
            k."시가총액",
            latest_rsi.rsi
        FROM tb_gwansim_stock s
        LEFT JOIN tb_kospi k
            ON s.shcode = k."코드"
        LEFT JOIN (
            SELECT DISTINCT ON (code)
                code,
                ROUND(rsi14::numeric, 0) AS rsi
            FROM tb_ilbong
            WHERE rsi14 IS NOT NULL
              AND code IN (SELECT shcode FROM tb_gwansim_stock WHERE group_id = :group_id)
            ORDER BY code, date DESC
        ) latest_rsi
            ON s.shcode = latest_rsi.code
        WHERE s.group_id = :group_id
        ORDER BY s.order_no ASC, s.shcode ASC
    """)
    try:
        with engine.connect() as conn:
            return conn.execute(sql, {"group_id": int(group_id)}).fetchall()
    except Exception as e:
        print(f"관심종목 조회 중 오류 발생: {e}")
        return []









DEFAULT_CHECKBOXES = {
    "toggleMA": True,
    "toggleEMA26": False,
    "toggleBollinger": False,
    "toggleIlmok": False,
    "toggleRSI": False,
    "toggleMACD": True,
    "toggleFlow": True,
}


def create_tb_checkbox(verbose: bool = False) -> bool:
    sql = text("""
        CREATE TABLE IF NOT EXISTS tb_checkbox (
            checkbox_id VARCHAR(50) PRIMARY KEY,
            checked BOOLEAN NOT NULL DEFAULT TRUE
        )
    """)
    insert_default_sql = text("""
        INSERT INTO tb_checkbox (checkbox_id, checked)
        VALUES (:checkbox_id, :checked)
        ON CONFLICT (checkbox_id) DO NOTHING
    """)
    try:
        with engine.begin() as conn:
            conn.execute(sql)
            for checkbox_id, checked in DEFAULT_CHECKBOXES.items():
                conn.execute(
                    insert_default_sql,
                    {"checkbox_id": checkbox_id, "checked": bool(checked)},
                )
        if verbose:
            print("PostgreSQL: tb_checkbox 준비 완료")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_checkbox 생성 오류: {e}")
        return False


def update_tb_checkbox(checkbox_id: str, checked: bool) -> bool:
    if not checkbox_id:
        return False
    try:
        create_tb_checkbox()
        sql = text("""
            INSERT INTO tb_checkbox (checkbox_id, checked)
            VALUES (:checkbox_id, :checked)
            ON CONFLICT (checkbox_id)
            DO UPDATE SET checked = EXCLUDED.checked
        """)
        with engine.begin() as conn:
            conn.execute(
                sql,
                {"checkbox_id": str(checkbox_id), "checked": bool(checked)},
            )
        return True
    except Exception as e:
        print(f"PostgreSQL tb_checkbox 저장 오류: {e}")
        return False


def select_tb_checkbox() -> dict:
    try:
        create_tb_checkbox()
        sql = text("SELECT checkbox_id, checked FROM tb_checkbox")
        with engine.connect() as conn:
            rows = conn.execute(sql).fetchall()

        result = dict(DEFAULT_CHECKBOXES)
        for checkbox_id, checked in rows:
            result[str(checkbox_id)] = bool(checked)
        return result
    except Exception as e:
        print(f"PostgreSQL tb_checkbox 조회 오류: {e}")
        return dict(DEFAULT_CHECKBOXES)






def select_macd_strategy_stocks(mode: str = "buy") -> list[dict]:
    if mode == "sell":
        cond = "prev_macd >= prev_macd9 AND curr_macd < curr_macd9"
        day_cond = """NOT EXISTS (SELECT 1 FROM ranked r1 JOIN ranked r2 ON r1.code = r2.code AND r2.rn = r1.rn + 1 WHERE r1.code = p.code AND r1.rn <= 10 AND r1.macd >= r1.macd9 AND r2.macd < r2.macd9)"""
    elif mode == "etc":
        cond = (
            "NOT ((prev_macd <= prev_macd9 AND curr_macd > curr_macd9) "
            "OR (prev_macd >= prev_macd9 AND curr_macd < curr_macd9))"
        )
        day_cond = "TRUE"
    else:
        cond = "prev_macd <= prev_macd9 AND curr_macd > curr_macd9"
        day_cond = """NOT EXISTS (SELECT 1 FROM ranked r1 JOIN ranked r2 ON r1.code = r2.code AND r2.rn = r1.rn + 1 WHERE r1.code = p.code AND r1.rn <= 10 AND r1.macd < r1.macd9 AND r2.macd >= r2.macd9)"""

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(i.code AS TEXT), 6, '0') AS code,
                i.macd,
                i.macd9,
                ROW_NUMBER() OVER (PARTITION BY i.code ORDER BY i.date DESC) AS rn
            FROM tb_ilbong i
            WHERE i.macd IS NOT NULL AND i.macd9 IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN macd END) AS curr_macd,
                MAX(CASE WHEN rn = 1 THEN macd9 END) AS curr_macd9,
                MAX(CASE WHEN rn = 2 THEN macd END) AS prev_macd,
                MAX(CASE WHEN rn = 2 THEN macd9 END) AS prev_macd9
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE p.prev_macd IS NOT NULL
          AND p.curr_macd IS NOT NULL
          AND ({cond})
          AND ({day_cond})
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_macd_series_by_codes(codes: list[str], limit_days: int = 150) -> dict[str, dict]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, date, macd, macd9
        FROM (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                REPLACE(CAST(date AS TEXT), '-', '') AS date,
                macd,
                macd9,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
            FROM tb_ilbong
            WHERE LPAD(CAST(code AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_days
        ORDER BY code, date ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_days": limit_days}).mappings().all()
        ]

    result_map: dict[str, dict] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = {"date": [], "macd": [], "macd9": []}
        result_map[c]["date"].append(str(r["date"] or ""))
        result_map[c]["macd"].append(float(r["macd"]) if r["macd"] is not None else None)
        result_map[c]["macd9"].append(float(r["macd9"]) if r["macd9"] is not None else None)
    return result_map









def select_hoga_strategy_stocks(mode: str = "buy") -> list[dict]:
    # 매수 조건
    buy_condition = """
        COALESCE(h.bid_rem1, 0) >= 500
        AND COALESCE(h.bid_rem2, 0) >= 300
        AND COALESCE(h.offer_rem1, 0) < COALESCE(h.bid_rem1, 0) / 10.0
        AND COALESCE(h.offer_rem2, 0) < COALESCE(h.bid_rem1, 0) / 10.0
        AND COALESCE(h.offer_rem3, 0) < COALESCE(h.bid_rem1, 0) / 10.0
        AND COALESCE(h.offer_rem4, 0) < COALESCE(h.bid_rem1, 0) / 10.0
        AND COALESCE(h.offer_rem5, 0) < COALESCE(h.bid_rem1, 0) / 10.0
    """

    # 매도 조건
    sell_condition = """
        COALESCE(h.offer_rem1, 0) >= 500
        AND COALESCE(h.offer_rem2, 0) >= 300
        AND COALESCE(h.bid_rem1, 0) < COALESCE(h.offer_rem1, 0) / 10.0
        AND COALESCE(h.bid_rem2, 0) < COALESCE(h.offer_rem1, 0) / 10.0
        AND COALESCE(h.bid_rem3, 0) < COALESCE(h.offer_rem1, 0) / 10.0
        AND COALESCE(h.bid_rem4, 0) < COALESCE(h.offer_rem1, 0) / 10.0
        AND COALESCE(h.bid_rem5, 0) < COALESCE(h.offer_rem1, 0) / 10.0
    """

    if mode == "buy":
        where_clause = f"({buy_condition})"
    elif mode == "sell":
        where_clause = f"({sell_condition})"
    else:
        where_clause = f"NOT ({buy_condition}) AND NOT ({sell_condition})"

    cols = [
        "LPAD(CAST(h.code AS TEXT), 6, '0') AS code",
        'COALESCE(k."종목명", LPAD(CAST(h.code AS TEXT), 6, \'0\')) AS name',
    ]

    for i in range(1, 11):
        cols.append(f"h.offer{i}")
        cols.append(f"h.offer_rem{i}")
        cols.append(f"h.bid{i}")
        cols.append(f"h.bid_rem{i}")

    cols.append("h.updated_at")

    sql = text(f"""
        SELECT
            {", ".join(cols)}
        FROM tb_hoga h
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = LPAD(CAST(h.code AS TEXT), 6, '0')
        WHERE {where_clause}
        ORDER BY COALESCE(k."순위", 999999), h.code
    """)

    with engine.connect() as conn:
        rows = [dict(r) for r in conn.execute(sql).mappings().all()]

    rem_keys = (
        [f"offer_rem{i}" for i in range(1, 11)]
        + [f"bid_rem{i}" for i in range(1, 11)]
    )

    for row in rows:
        vals = [float(row.get(k) or 0) for k in rem_keys]
        row["max_rem"] = max(vals) if vals and max(vals) > 0 else 1

        if row.get("updated_at") is not None:
            row["updated_at"] = str(row["updated_at"])

    return rows







def select_rsi_strategy_stocks(mode: str = "buy") -> list[dict]:
    if mode == "sell":
        cond = "prev_rsi >= 70 AND curr_rsi < prev_rsi"
    elif mode == "etc":
        cond = (
            "NOT ((prev_rsi <= 30 AND curr_rsi > prev_rsi) "
            "OR (prev_rsi >= 70 AND curr_rsi < prev_rsi))"
        )
    else:  # buy: RSI가 30 이하에서 상승하면 매수
        cond = "prev_rsi <= 30 AND curr_rsi > prev_rsi"

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(i.code AS TEXT), 6, '0') AS code,
                i.rsi14,
                ROW_NUMBER() OVER (PARTITION BY i.code ORDER BY i.date DESC) AS rn
            FROM tb_ilbong i
            WHERE i.rsi14 IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN rsi14 END) AS curr_rsi,
                MAX(CASE WHEN rn = 2 THEN rsi14 END) AS prev_rsi
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE p.prev_rsi IS NOT NULL
          AND p.curr_rsi IS NOT NULL
          AND ({cond})
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]





def select_rsi_series_by_codes(codes: list[str], limit_days: int = 150) -> dict[str, dict]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, date, rsi14
        FROM (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                REPLACE(CAST(date AS TEXT), '-', '') AS date,
                rsi14,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
            FROM tb_ilbong
            WHERE LPAD(CAST(code AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_days
        ORDER BY code, date ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_days": limit_days}).mappings().all()
        ]

    result_map: dict[str, dict] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = {"date": [], "rsi14": []}
        result_map[c]["date"].append(str(r["date"] or ""))
        val = r["rsi14"]
        if val is None:
            cleaned = None
        else:
            f = float(val)
            cleaned = None if (math.isnan(f) or math.isinf(f)) else f
        result_map[c]["rsi14"].append(cleaned)
    return result_map

















def select_bol_strategy_stocks(mode: str = "buy") -> list[dict]:
    if mode == "sell":
        cond = "prev_close >= prev_bol_u AND curr_close < curr_bol_u"
    elif mode == "etc":
        cond = (
            "NOT ((prev_close <= prev_bol_l AND curr_close > curr_bol_l) "
            "OR (prev_close >= prev_bol_u AND curr_close < curr_bol_u))"
        )
    else:  # buy: 볼린저 하단 돌파/반등
        cond = "prev_close <= prev_bol_l AND curr_close > curr_bol_l"

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(i.code AS TEXT), 6, '0') AS code,
                i.close,
                i.bol_u,
                i.bol_l,
                ROW_NUMBER() OVER (PARTITION BY i.code ORDER BY i.date DESC) AS rn
            FROM tb_ilbong i
            WHERE i.close IS NOT NULL
              AND i.bol_u IS NOT NULL
              AND i.bol_l IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN close END) AS curr_close,
                MAX(CASE WHEN rn = 2 THEN close END) AS prev_close,
                MAX(CASE WHEN rn = 1 THEN bol_u END) AS curr_bol_u,
                MAX(CASE WHEN rn = 2 THEN bol_u END) AS prev_bol_u,
                MAX(CASE WHEN rn = 1 THEN bol_l END) AS curr_bol_l,
                MAX(CASE WHEN rn = 2 THEN bol_l END) AS prev_bol_l
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE p.prev_close IS NOT NULL
          AND p.curr_close IS NOT NULL
          AND p.prev_bol_u IS NOT NULL
          AND p.curr_bol_u IS NOT NULL
          AND p.prev_bol_l IS NOT NULL
          AND p.curr_bol_l IS NOT NULL
          AND ({cond})
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_bol_series_by_codes(codes: list[str], limit_days: int = 150) -> dict[str, dict]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, date, open, high, low, close, bol_u, bol_l, ma20, ma60, ma120
        FROM (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                REPLACE(CAST(date AS TEXT), '-', '') AS date,
                open,
                high,
                low,
                close,
                bol_u,
                bol_l,
                ma20,
                ma60,
                ma120,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
            FROM tb_ilbong
            WHERE LPAD(CAST(code AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_days
        ORDER BY code, date ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_days": limit_days}).mappings().all()
        ]

    fields = ["open", "high", "low", "close", "bol_u", "bol_l", "ma20", "ma60", "ma120"]
    result_map: dict[str, dict] = {}

    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = {"date": []}
            for col in fields:
                result_map[c][col] = []

        result_map[c]["date"].append(str(r["date"] or ""))
        for col in fields:
            raw = r.get(col)
            if raw is None:
                cleaned = None
            else:
                f = float(raw)
                cleaned = None if (math.isnan(f) or math.isinf(f)) else f
            result_map[c][col].append(cleaned)

    return result_map



def select_ilmok_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_condition = """
        ilmok_dolpa = '상향돌파'
        AND COALESCE(dolpa3, '') <> '상향돌파'
        AND COALESCE(dolpa5, '') <> '상향돌파'
        AND COALESCE(dolpa10, '') <> '상향돌파'
    """

    sell_condition = """
        ilmok_dolpa = '하향돌파'
        AND COALESCE(dolpa3, '') <> '하향돌파'
        AND COALESCE(dolpa5, '') <> '하향돌파'
        AND COALESCE(dolpa10, '') <> '하향돌파'
    """

    if mode == "sell":
        condition = f"row_no = 1 AND ({sell_condition})"
    elif mode == "etc":
        condition = f"""
            row_no = 1
            AND (
                ilmok_dolpa IS NULL
                OR ilmok_dolpa NOT IN ('상향돌파', '하향돌파')
                OR (
                    NOT ({buy_condition})
                    AND NOT ({sell_condition})
                )
            )
        """
    else:
        condition = f"row_no = 1 AND ({buy_condition})"

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                ilmok_dolpa,
                LAG(ilmok_dolpa, 3) OVER (PARTITION BY code ORDER BY date) AS dolpa3,
                LAG(ilmok_dolpa, 5) OVER (PARTITION BY code ORDER BY date) AS dolpa5,
                LAG(ilmok_dolpa, 10) OVER (PARTITION BY code ORDER BY date) AS dolpa10,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS row_no
            FROM tb_ilbong
        )
        SELECT
            r.code,
            COALESCE(k."종목명", r.code) AS name
        FROM ranked r
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = r.code
        WHERE {condition}
        ORDER BY COALESCE(k."순위", 999999), r.code
    """)

    with engine.connect() as conn:
        return [dict(row) for row in conn.execute(sql).mappings().all()]


def select_ilmok_series_by_codes(codes: list[str], limit_days: int = 150) -> dict[str, dict]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, date, open, high, low, close, ilmok_a, ilmok_b, ilmok_dolpa, ilmok_yang
        FROM (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                REPLACE(CAST(date AS TEXT), '-', '') AS date,
                open,
                high,
                low,
                close,
                ilmok_a,
                ilmok_b,
                ilmok_dolpa,
                ilmok_yang,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
            FROM tb_ilbong
            WHERE LPAD(CAST(code AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_days
        ORDER BY code, date ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(row)
            for row in conn.execute(sql, {"codes": clean_codes, "limit_days": limit_days}).mappings().all()
        ]

    num_fields = ["open", "high", "low", "close", "ilmok_a", "ilmok_b"]
    str_fields = ["ilmok_dolpa", "ilmok_yang"]
    result_map: dict[str, dict] = {}

    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = {"date": []}
            for col in num_fields + str_fields:
                result_map[c][col] = []

        result_map[c]["date"].append(str(r["date"] or ""))
        for col in num_fields:
            raw = r.get(col)
            if raw is None:
                cleaned = None
            else:
                f = float(raw)
                cleaned = None if (math.isnan(f) or math.isinf(f)) else f
            result_map[c][col].append(cleaned)

        for col in str_fields:
            raw = r.get(col)
            result_map[c][col].append(None if raw is None else str(raw))

    return result_map











def select_vol_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_condition = """
        row_no = 1
        AND vol15 > vol7
        AND vol15 > vol3
        AND vol10 > vol3
        AND vol7 > vol3
        AND vol5 > vol1
        AND vol3 > vol1
        AND vol2 > vol1
        AND volume >= vol1 * 2
    """

    sell_condition = """
        row_no = 1
        AND vol15 < vol7
        AND vol15 < vol3
        AND vol10 < vol3
        AND vol7 < vol3
        AND vol5 < vol1
        AND vol3 < vol1
        AND vol2 < vol1
        AND volume <= vol1 * 0.5
    """

    if mode == "sell":
        condition = sell_condition
    elif mode == "etc":
        condition = f"""
            row_no = 1
            AND NOT ({buy_condition.replace('row_no = 1\n        AND ', '')})
            AND NOT ({sell_condition.replace('row_no = 1\n        AND ', '')})
        """
    else:
        condition = buy_condition

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                volume,
                LAG(volume, 1) OVER (PARTITION BY code ORDER BY date) AS vol1,
                LAG(volume, 2) OVER (PARTITION BY code ORDER BY date) AS vol2,
                LAG(volume, 3) OVER (PARTITION BY code ORDER BY date) AS vol3,
                LAG(volume, 5) OVER (PARTITION BY code ORDER BY date) AS vol5,
                LAG(volume, 7) OVER (PARTITION BY code ORDER BY date) AS vol7,
                LAG(volume, 10) OVER (PARTITION BY code ORDER BY date) AS vol10,
                LAG(volume, 15) OVER (PARTITION BY code ORDER BY date) AS vol15,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS row_no
            FROM tb_ilbong
        )
        SELECT
            r.code,
            COALESCE(k."종목명", r.code) AS name
        FROM ranked r
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = r.code
        WHERE {condition}
        ORDER BY COALESCE(k."순위", 999999), r.code
    """)

    with engine.connect() as conn:
        return [dict(row) for row in conn.execute(sql).mappings().all()]


def select_vol_series_by_codes(codes: list[str], limit_days: int = 150) -> dict[str, dict]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, date, open, high, low, close, volume, ma20
        FROM (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                REPLACE(CAST(date AS TEXT), '-', '') AS date,
                open,
                high,
                low,
                close,
                volume,
                ma20,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
            FROM tb_ilbong
            WHERE LPAD(CAST(code AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_days
        ORDER BY code, date ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(row)
            for row in conn.execute(sql, {"codes": clean_codes, "limit_days": limit_days}).mappings().all()
        ]

    fields = ["open", "high", "low", "close", "volume", "ma20"]
    result_map: dict[str, dict] = {}

    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = {"date": []}
            for col in fields:
                result_map[c][col] = []

        result_map[c]["date"].append(str(r["date"] or ""))
        for col in fields:
            raw = r.get(col)
            if raw is None:
                cleaned = None
            else:
                f = float(raw)
                cleaned = None if (math.isnan(f) or math.isinf(f)) else f
            result_map[c][col].append(cleaned)

    return result_map







def select_ma5_strategy_stocks(mode: str = "buy") -> list[dict]:
    if mode == "sell":
        cond = "prev_close >= prev_ma5 AND curr_close < curr_ma5"
    elif mode == "etc":
        cond = (
            "NOT ((prev_close <= prev_ma5 AND curr_close > curr_ma5) "
            "OR (prev_close >= prev_ma5 AND curr_close < curr_ma5))"
        )
    else:  # buy: 종가가 5일선 하향/이탈 상태에서 상향 돌파/반등
        cond = "prev_close <= prev_ma5 AND curr_close > curr_ma5"

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(i.code AS TEXT), 6, '0') AS code,
                i.close,
                i.ma5,
                ROW_NUMBER() OVER (PARTITION BY i.code ORDER BY i.date DESC) AS rn
            FROM tb_ilbong i
            WHERE i.close IS NOT NULL
              AND i.ma5 IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN close END) AS curr_close,
                MAX(CASE WHEN rn = 2 THEN close END) AS prev_close,
                MAX(CASE WHEN rn = 1 THEN ma5 END) AS curr_ma5,
                MAX(CASE WHEN rn = 2 THEN ma5 END) AS prev_ma5
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE p.prev_close IS NOT NULL
          AND p.curr_close IS NOT NULL
          AND p.prev_ma5 IS NOT NULL
          AND p.curr_ma5 IS NOT NULL
          AND ({cond})
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_ma5_series_by_codes(codes: list[str], limit_days: int = 150) -> dict[str, dict]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, date, open, high, low, close, ma5, ma20
        FROM (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                REPLACE(CAST(date AS TEXT), '-', '') AS date,
                open,
                high,
                low,
                close,
                ma5,
                ma20,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
            FROM tb_ilbong
            WHERE LPAD(CAST(code AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_days
        ORDER BY code, date ASC
    """)



    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_days": limit_days}).mappings().all()
        ]














    fields = ["open", "high", "low", "close", "ma5", "ma20"]
    result_map: dict[str, dict] = {}

    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = {"date": []}
            for col in fields:
                result_map[c][col] = []

        result_map[c]["date"].append(str(r["date"] or ""))
        for col in fields:
            raw = r.get(col)
            if raw is None:
                cleaned = None
            else:
                f = float(raw)
                cleaned = None if (math.isnan(f) or math.isinf(f)) else f
            result_map[c][col].append(cleaned)

    return result_map






def select_ma20_strategy_stocks(mode: str = "buy") -> list[dict]:
    if mode == "sell":
        cond = "prev_close >= prev_ma20 AND curr_close < curr_ma20"
    elif mode == "etc":
        cond = (
            "NOT ((prev_close <= prev_ma20 AND curr_close > curr_ma20) "
            "OR (prev_close >= prev_ma20 AND curr_close < curr_ma20))"
        )
    else:  # buy: 종가가 20일선 상향 돌파/반등
        cond = "prev_close <= prev_ma20 AND curr_close > curr_ma20"

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(i.code AS TEXT), 6, '0') AS code,
                i.close,
                i.ma20,
                ROW_NUMBER() OVER (PARTITION BY i.code ORDER BY i.date DESC) AS rn
            FROM tb_ilbong i
            WHERE i.close IS NOT NULL
              AND i.ma20 IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN close END) AS curr_close,
                MAX(CASE WHEN rn = 2 THEN close END) AS prev_close,
                MAX(CASE WHEN rn = 1 THEN ma20 END) AS curr_ma20,
                MAX(CASE WHEN rn = 2 THEN ma20 END) AS prev_ma20
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE p.prev_close IS NOT NULL
          AND p.curr_close IS NOT NULL
          AND p.prev_ma20 IS NOT NULL
          AND p.curr_ma20 IS NOT NULL
          AND ({cond})
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_ma20_series_by_codes(codes: list[str], limit_days: int = 150) -> dict[str, dict]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, date, open, high, low, close, ma20, ma60
        FROM (
            SELECT
                LPAD(CAST(code AS TEXT), 6, '0') AS code,
                REPLACE(CAST(date AS TEXT), '-', '') AS date,
                open,
                high,
                low,
                close,
                ma20,
                ma60,
                ROW_NUMBER() OVER (PARTITION BY code ORDER BY date DESC) AS rn
            FROM tb_ilbong
            WHERE LPAD(CAST(code AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_days
        ORDER BY code, date ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_days": limit_days}).mappings().all()
        ]

    fields = ["open", "high", "low", "close", "ma20", "ma60"]
    result_map: dict[str, dict] = {}

    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = {"date": []}
            for col in fields:
                result_map[c][col] = []

        result_map[c]["date"].append(str(r["date"] or ""))
        for col in fields:
            raw = r.get(col)
            if raw is None:
                cleaned = None
            else:
                f = float(raw)
                cleaned = None if (math.isnan(f) or math.isinf(f)) else f
            result_map[c][col].append(cleaned)

    return result_map




def select_sales_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_sales IS NOT NULL
        AND curr_sales IS NOT NULL
        AND prev_sales > 0
        AND curr_sales > prev_sales
    """

    sell_cond = """
        prev_sales IS NOT NULL
        AND curr_sales IS NOT NULL
        AND prev_sales > 0
        AND curr_sales < prev_sales
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: 직전 기간 대비 매출 증가
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."매출",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0'), f."구분"
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."매출" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "매출" END) AS curr_sales,
                MAX(CASE WHEN rn = 2 THEN "매출" END) AS prev_sales
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_sales_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "매출", "영업이익"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "매출",
                "영업이익",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        sales_raw = r.get("매출")
        profit_raw = r.get("영업이익")

        sales_val = None
        if sales_raw is not None:
            f_sales = float(sales_raw)
            sales_val = None if (math.isnan(f_sales) or math.isinf(f_sales)) else f_sales

        profit_val = None
        if profit_raw is not None:
            f_profit = float(profit_raw)
            profit_val = None if (math.isnan(f_profit) or math.isinf(f_profit)) else f_profit

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "매출": sales_val,
            "영업이익": profit_val,
        })

    return result_map



def select_salesqoq_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_sales_qoq IS NOT NULL
        AND curr_sales_qoq IS NOT NULL
        AND curr_sales_qoq > 0
        AND curr_sales_qoq > prev_sales_qoq
    """

    sell_cond = """
        prev_sales_qoq IS NOT NULL
        AND curr_sales_qoq IS NOT NULL
        AND curr_sales_qoq < 0
        AND curr_sales_qoq < prev_sales_qoq
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: 매출 QoQ 양수이면서 직전 기간 대비 성장률 확대
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."매출QOQ",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0')
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."매출QOQ" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "매출QOQ" END) AS curr_sales_qoq,
                MAX(CASE WHEN rn = 2 THEN "매출QOQ" END) AS prev_sales_qoq
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_salesqoq_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "매출QOQ", "영업이익QOQ"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "매출QOQ",
                "영업이익QOQ",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        sales_qoq_raw = r.get("매출QOQ")
        profit_qoq_raw = r.get("영업이익QOQ")

        sales_qoq_val = None
        if sales_qoq_raw is not None:
            f_sales_qoq = float(sales_qoq_raw)
            sales_qoq_val = None if (math.isnan(f_sales_qoq) or math.isinf(f_sales_qoq)) else f_sales_qoq

        profit_qoq_val = None
        if profit_qoq_raw is not None:
            f_profit_qoq = float(profit_qoq_raw)
            profit_qoq_val = None if (math.isnan(f_profit_qoq) or math.isinf(f_profit_qoq)) else f_profit_qoq

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "매출QOQ": sales_qoq_val,
            "영업이익QOQ": profit_qoq_val,
        })

    return result_map













def select_sales_strategy_stocks_year(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_sales IS NOT NULL
        AND curr_sales IS NOT NULL
        AND prev_sales > 0
        AND curr_sales > prev_sales
        AND prev_profit IS NOT NULL
        AND curr_profit IS NOT NULL
        AND curr_profit > prev_profit
    """

    sell_cond = """
        prev_sales IS NOT NULL
        AND curr_sales IS NOT NULL
        AND prev_sales > 0
        AND curr_sales < prev_sales
        AND prev_profit IS NOT NULL
        AND curr_profit IS NOT NULL
        AND curr_profit < prev_profit
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."매출",
                f."영업이익",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0'), f."구분"
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '연도'
              AND f."매출" IS NOT NULL
              AND f."영업이익" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "매출" END) AS curr_sales,
                MAX(CASE WHEN rn = 2 THEN "매출" END) AS prev_sales,
                MAX(CASE WHEN rn = 1 THEN "영업이익" END) AS curr_profit,
                MAX(CASE WHEN rn = 2 THEN "영업이익" END) AS prev_profit
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_sales_series_by_codes_year(codes: list[str], limit_periods: int = 5) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "매출", "영업이익"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "매출",
                "영업이익",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '연도'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        sales_raw = r.get("매출")
        profit_raw = r.get("영업이익")

        sales_val = None
        if sales_raw is not None:
            f_sales = float(sales_raw)
            sales_val = None if (math.isnan(f_sales) or math.isinf(f_sales)) else f_sales

        profit_val = None
        if profit_raw is not None:
            f_profit = float(profit_raw)
            profit_val = None if (math.isnan(f_profit) or math.isinf(f_profit)) else f_profit

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "매출": sales_val,
            "영업이익": profit_val,
        })

    return result_map





























def select_asset_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_asset IS NOT NULL
        AND curr_asset IS NOT NULL
        AND prev_asset > 0
        AND curr_asset > prev_asset
    """

    sell_cond = """
        prev_asset IS NOT NULL
        AND curr_asset IS NOT NULL
        AND prev_asset > 0
        AND curr_asset < prev_asset
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: 직전 분기 대비 자산 증가
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."자산",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0')
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."자산" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "자산" END) AS curr_asset,
                MAX(CASE WHEN rn = 2 THEN "자산" END) AS prev_asset
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_asset_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "자산", "부채"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "자산",
                "부채",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        asset_raw = r.get("자산")
        debt_raw = r.get("부채")

        asset_val = None
        if asset_raw is not None:
            f_asset = float(asset_raw)
            asset_val = None if (math.isnan(f_asset) or math.isinf(f_asset)) else f_asset

        debt_val = None
        if debt_raw is not None:
            f_debt = float(debt_raw)
            debt_val = None if (math.isnan(f_debt) or math.isinf(f_debt)) else f_debt

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "자산": asset_val,
            "부채": debt_val,
        })

    return result_map




def select_cf_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        curr_ocf IS NOT NULL
        AND curr_fcf IS NOT NULL
        AND curr_ocf > 0
        AND curr_fcf > 0
        AND (prev_ocf IS NULL OR curr_ocf >= prev_ocf)
    """

    sell_cond = """
        curr_ocf IS NOT NULL
        AND curr_fcf IS NOT NULL
        AND (curr_ocf < 0 OR curr_fcf < 0)
        AND (prev_ocf IS NULL OR curr_ocf <= prev_ocf)
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: 영업현금흐름 및 FCF 양수 + 개선/유지
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."영업현금흐름",
                f."FCF",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0')
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."영업현금흐름" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "영업현금흐름" END) AS curr_ocf,
                MAX(CASE WHEN rn = 2 THEN "영업현금흐름" END) AS prev_ocf,
                MAX(CASE WHEN rn = 1 THEN "FCF" END) AS curr_fcf
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_cf_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "영업현금흐름", "투자현금흐름", "재무현금흐름", "FCF"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "영업현금흐름",
                "투자현금흐름",
                "재무현금흐름",
                "FCF",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    num_cols = ["영업현금흐름", "투자현금흐름", "재무현금흐름", "FCF"]
    result_map: dict[str, list[dict]] = {}

    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        item = {"기간": str(r.get("기간") or "")}
        for col in num_cols:
            raw = r.get(col)
            if raw is None:
                item[col] = None
            else:
                f = float(raw)
                item[col] = None if (math.isnan(f) or math.isinf(f)) else f

        result_map[c].append(item)

    return result_map





def select_eps_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_eps IS NOT NULL
        AND curr_eps IS NOT NULL
        AND curr_eps > 0
        AND curr_eps > prev_eps
    """

    sell_cond = """
        prev_eps IS NOT NULL
        AND curr_eps IS NOT NULL
        AND curr_eps < prev_eps
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: 직전 분기 대비 EPS 증가 및 양수
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."EPS",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0')
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."EPS" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "EPS" END) AS curr_eps,
                MAX(CASE WHEN rn = 2 THEN "EPS" END) AS prev_eps
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_eps_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "EPS"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "EPS",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        eps_raw = r.get("EPS")
        eps_val = None
        if eps_raw is not None:
            f_eps = float(eps_raw)
            eps_val = None if (math.isnan(f_eps) or math.isinf(f_eps)) else f_eps

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "EPS": eps_val,
        })

    return result_map










def select_epsqoq_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_eps_qoq IS NOT NULL
        AND curr_eps_qoq IS NOT NULL
        AND curr_eps_qoq > 0
        AND curr_eps_qoq > prev_eps_qoq
    """

    sell_cond = """
        prev_eps_qoq IS NOT NULL
        AND curr_eps_qoq IS NOT NULL
        AND curr_eps_qoq < 0
        AND curr_eps_qoq < prev_eps_qoq
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: EPS QoQ 양수이면서 직전 기간 대비 성장률 확대
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."EPSQOQ",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0')
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."EPSQOQ" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "EPSQOQ" END) AS curr_eps_qoq,
                MAX(CASE WHEN rn = 2 THEN "EPSQOQ" END) AS prev_eps_qoq
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_epsqoq_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "EPSQOQ"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "EPSQOQ",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        eps_qoq_raw = r.get("EPSQOQ")
        eps_qoq_val = None
        if eps_qoq_raw is not None:
            f_eps_qoq = float(eps_qoq_raw)
            eps_qoq_val = None if (math.isnan(f_eps_qoq) or math.isinf(f_eps_qoq)) else f_eps_qoq

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "EPSQOQ": eps_qoq_val,
        })

    return result_map





def select_margin_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_margin IS NOT NULL
        AND curr_margin IS NOT NULL
        AND curr_margin > 0
        AND curr_margin > prev_margin
    """

    sell_cond = """
        prev_margin IS NOT NULL
        AND curr_margin IS NOT NULL
        AND curr_margin < prev_margin
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: 영업이익률 양수이면서 직전 분기 대비 개선
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."영업이익률",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0')
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."영업이익률" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "영업이익률" END) AS curr_margin,
                MAX(CASE WHEN rn = 2 THEN "영업이익률" END) AS prev_margin
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_margin_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "영업이익률"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "영업이익률",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        margin_raw = r.get("영업이익률")
        margin_val = None
        if margin_raw is not None:
            f_margin = float(margin_raw)
            margin_val = None if (math.isnan(f_margin) or math.isinf(f_margin)) else f_margin

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "영업이익률": margin_val,
        })

    return result_map




def select_roe_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_roe IS NOT NULL
        AND curr_roe IS NOT NULL
        AND curr_roe > 0
        AND curr_roe > prev_roe
    """

    sell_cond = """
        prev_roe IS NOT NULL
        AND curr_roe IS NOT NULL
        AND curr_roe < prev_roe
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: ROE 양수이면서 직전 분기 대비 개선
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."ROE",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0')
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."ROE" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "ROE" END) AS curr_roe,
                MAX(CASE WHEN rn = 2 THEN "ROE" END) AS prev_roe
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_roe_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "ROE"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "ROE",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        roe_raw = r.get("ROE")
        roe_val = None
        if roe_raw is not None:
            f_roe = float(roe_raw)
            roe_val = None if (math.isnan(f_roe) or math.isinf(f_roe)) else f_roe

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "ROE": roe_val,
        })

    return result_map


def select_dept_strategy_stocks(mode: str = "buy") -> list[dict]:
    buy_cond = """
        prev_dept IS NOT NULL
        AND curr_dept IS NOT NULL
        AND curr_dept < prev_dept
    """

    sell_cond = """
        prev_dept IS NOT NULL
        AND curr_dept IS NOT NULL
        AND curr_dept > prev_dept
    """

    if mode == "sell":
        cond = sell_cond
    elif mode == "etc":
        cond = f"NOT (({buy_cond}) OR ({sell_cond}))"
    else:  # buy: 직전 분기 대비 부채비율 감소
        cond = buy_cond

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(f."코드" AS TEXT), 6, '0') AS code,
                f."기간",
                f."부채비율",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST(f."코드" AS TEXT), 6, '0')
                    ORDER BY f."기간" DESC
                ) AS rn
            FROM tb_naver_fin f
            WHERE f."구분" = '분기'
              AND f."부채비율" IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN "부채비율" END) AS curr_dept,
                MAX(CASE WHEN rn = 2 THEN "부채비율" END) AS prev_dept
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name
        FROM pivoted p
        LEFT JOIN tb_kospi k
            ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        WHERE {cond}
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sql).mappings().all()]


def select_dept_series_by_codes(codes: list[str], limit_periods: int = 8) -> dict[str, list[dict]]:
    clean_codes = [str(c).strip().zfill(6) for c in codes if str(c).strip()]
    if not clean_codes:
        return {}

    sql = text("""
        SELECT code, "기간", "부채비율"
        FROM (
            SELECT
                LPAD(CAST("코드" AS TEXT), 6, '0') AS code,
                "기간",
                "부채비율",
                ROW_NUMBER() OVER (
                    PARTITION BY LPAD(CAST("코드" AS TEXT), 6, '0')
                    ORDER BY "기간" DESC
                ) AS rn
            FROM tb_naver_fin
            WHERE "구분" = '분기'
              AND LPAD(CAST("코드" AS TEXT), 6, '0') = ANY(:codes)
        ) t
        WHERE rn <= :limit_periods
        ORDER BY code, "기간" ASC
    """)

    with engine.connect() as conn:
        rows = [
            dict(r)
            for r in conn.execute(sql, {"codes": clean_codes, "limit_periods": limit_periods}).mappings().all()
        ]

    result_map: dict[str, list[dict]] = {}
    for r in rows:
        c = r["code"]
        if c not in result_map:
            result_map[c] = []

        dept_raw = r.get("부채비율")
        dept_val = None
        if dept_raw is not None:
            f_dept = float(dept_raw)
            dept_val = None if (math.isnan(f_dept) or math.isinf(f_dept)) else f_dept

        result_map[c].append({
            "기간": str(r.get("기간") or ""),
            "부채비율": dept_val,
        })

    return result_map




# ============================================================
# 일봉 첫 번째·마지막 종목 저장 현황 조회
# ============================================================

def select_tb_ilbong_date():
    """시가총액 기준 첫 번째·마지막 종목의 일봉 저장 현황을 조회합니다."""

    sql = """
        WITH boundary AS (
            (
                SELECT
                    "코드" AS code,
                    "종목명" AS name,
                    1 AS sort_order
                FROM tb_kospi
                ORDER BY "시가총액" DESC NULLS LAST, "코드"
                LIMIT 1
            )
            UNION ALL
            (
                SELECT
                    "코드" AS code,
                    "종목명" AS name,
                    2 AS sort_order
                FROM tb_kospi
                ORDER BY "시가총액" ASC NULLS LAST, "코드" DESC
                LIMIT 1
            )
        )
        SELECT
            b.sort_order,
            b.code,
            b.name,
            COUNT(i.date) AS row_count,
            MAX(i.date) AS last_date
        FROM boundary b
        LEFT JOIN tb_ilbong i
            ON i.code = LPAD(b.code::text, 6, '0')
        GROUP BY
            b.sort_order,
            b.code,
            b.name
        ORDER BY b.sort_order
    """

    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql)).mappings().all()
            return [dict(row) for row in rows]

    except Exception as e:
        print(f"PostgreSQL 일봉 저장 현황 조회 오류: {e}", flush=True)
        return []
    
















# ============================================================
# 주문 체결 내역 테이블
# ============================================================

def create_tb_order(verbose: bool = False) -> bool:
    """API 원본 체결 데이터를 저장하는 tb_order 테이블 생성."""

    sql = """
        CREATE TABLE IF NOT EXISTS tb_order (
            id BIGSERIAL PRIMARY KEY,
            account_id VARCHAR(30) NOT NULL,
            order_date DATE,
            raw_hash VARCHAR(64) NOT NULL,
            raw_data JSONB NOT NULL,
            saved_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

            UNIQUE (account_id, raw_hash)
        )
    """

    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            conn.execute(text("""
                CREATE INDEX IF NOT EXISTS idx_order_account_date
                ON tb_order (account_id, order_date)
            """))

        if verbose:
            print("PostgreSQL: tb_order 테이블 준비 완료")

        return True

    except Exception as e:
        print(f"PostgreSQL tb_order 생성 오류: {e}")
        return False


def insert_tb_order(account_id, order_data, verbose: bool = False) -> bool:
    """API에서 받은 체결 데이터를 원본 JSON 형태로 저장."""

    import hashlib
    import json

    if not account_id or not order_data:
        return False

    if isinstance(order_data, dict):
        records = [order_data]
    else:
        records = list(order_data)

    rows = []

    for item in records:
        if not isinstance(item, dict):
            continue

        raw_json = json.dumps(
            item,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str
        )

        raw_hash = hashlib.sha256(
            raw_json.encode("utf-8")
        ).hexdigest()

        raw_date = item.get("ord_dt")
        order_date = None

        if raw_date:
            d = str(raw_date).replace("-", "")[:8]

            if len(d) == 8 and d.isdigit():
                order_date = (
                    f"{d[:4]}-{d[4:6]}-{d[6:8]}"
                )

        rows.append({
            "account_id": str(account_id),
            "order_date": order_date,
            "raw_hash": raw_hash,
            "raw_data": raw_json
        })

    if not rows:
        return False

    try:
        if not create_tb_order(verbose=verbose):
            return False

        sql = text("""
            INSERT INTO tb_order (
                account_id,
                order_date,
                raw_hash,
                raw_data
            )
            VALUES (
                :account_id,
                :order_date,
                :raw_hash,
                CAST(:raw_data AS JSONB)
            )
            ON CONFLICT (account_id, raw_hash)
            DO NOTHING
        """)

        with engine.begin() as conn:
            result = conn.execute(sql, rows)

        if verbose:
            print(
                f"PostgreSQL: tb_order 저장 완료 "
                f"({result.rowcount}건 신규)"
            )

        return True

    except Exception as e:
        print(f"PostgreSQL tb_order 저장 오류: {e}")
        return False


def select_tb_order(account_id, start_date=None, end_date=None):
    """계좌별 체결 원본 데이터 조회."""

    params = {"account_id": str(account_id)}
    where = ["account_id = :account_id"]

    if start_date:
        params["start_date"] = str(start_date).replace("-", "")
        where.append(
            "order_date >= TO_DATE(:start_date, 'YYYYMMDD')"
        )

    if end_date:
        params["end_date"] = str(end_date).replace("-", "")
        where.append(
            "order_date <= TO_DATE(:end_date, 'YYYYMMDD')"
        )

    sql = text(f"""
        SELECT
            id,
            account_id,
            order_date,
            raw_data,
            saved_at
        FROM tb_order
        WHERE {" AND ".join(where)}
        ORDER BY order_date DESC NULLS LAST, id DESC
    """)

    try:
        with engine.connect() as conn:
            rows = conn.execute(sql, params).mappings().all()

        return [dict(row) for row in rows]

    except Exception as e:
        print(f"PostgreSQL tb_order 조회 오류: {e}")
        return []


# ============================================================
# 예약 매도 테이블 (tb_medo)
# ============================================================

def create_tb_medo(verbose: bool = False) -> bool:
    """예약 매도 정보를 저장하는 tb_medo 테이블을 생성합니다."""
    sql = """
        CREATE TABLE IF NOT EXISTS tb_medo (
            id BIGSERIAL PRIMARY KEY,
            account_id VARCHAR(50) NOT NULL,
            stock_code VARCHAR(6) NOT NULL,
            stock_name VARCHAR(100) NOT NULL,
            position_type VARCHAR(20) NOT NULL DEFAULT 'normal',
            loan_date VARCHAR(8),
            buy_datetime TIMESTAMP,
            reserve_qty INTEGER NOT NULL,
            remaining_qty INTEGER NOT NULL,
            take_profit_price NUMERIC(12, 2) NOT NULL,
            stop_loss_price NUMERIC(12, 2) NOT NULL,
            sell_order_no VARCHAR(30),
            sell_order_nos JSONB NOT NULL DEFAULT '[]'::jsonb,
            strategy TEXT,
            status VARCHAR(30) NOT NULL DEFAULT 'ACTIVE',
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            completed_at TIMESTAMPTZ,
            completed_reason TEXT,
            next_retry_at TIMESTAMPTZ
        )
    """

    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            # 기존 테이블에도 일반/대주 구분 컬럼을 안전하게 추가합니다.
            conn.execute(text("ALTER TABLE tb_medo ADD COLUMN IF NOT EXISTS position_type VARCHAR(20) NOT NULL DEFAULT 'normal'"))
            conn.execute(text("ALTER TABLE tb_medo ALTER COLUMN position_type SET DEFAULT 'normal'"))
            conn.execute(text("ALTER TABLE tb_medo ADD COLUMN IF NOT EXISTS loan_date VARCHAR(8)"))
            conn.execute(text("ALTER TABLE tb_medo ADD COLUMN IF NOT EXISTS buy_datetime TIMESTAMP"))
            conn.execute(text("ALTER TABLE tb_medo ADD COLUMN IF NOT EXISTS sell_order_nos JSONB NOT NULL DEFAULT '[]'::jsonb"))
            conn.execute(text("ALTER TABLE tb_medo ADD COLUMN IF NOT EXISTS next_retry_at TIMESTAMPTZ"))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS tb_medo_fill (
                    id BIGSERIAL PRIMARY KEY,
                    reserve_id BIGINT NOT NULL REFERENCES tb_medo(id) ON DELETE CASCADE,
                    execution_key VARCHAR(160) NOT NULL,
                    order_no VARCHAR(30) NOT NULL,
                    execution_date VARCHAR(8),
                    execution_time VARCHAR(12),
                    execution_quantity INTEGER NOT NULL,
                    execution_price NUMERIC(14, 4) NOT NULL,
                    raw_data JSONB NOT NULL DEFAULT '{}'::jsonb,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (reserve_id, execution_key)
                )
            """))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_medo_fill_reserve ON tb_medo_fill (reserve_id)"))
            conn.execute(text("""
                CREATE INDEX IF NOT EXISTS idx_medo_status
                ON tb_medo (status)
            """))
            conn.execute(text("""
                CREATE INDEX IF NOT EXISTS idx_medo_account_stock
                ON tb_medo (account_id, stock_code)
            """))

        if verbose:
            print("PostgreSQL: tb_medo 테이블 준비 완료")
        return True

    except Exception as e:
        print(f"PostgreSQL tb_medo 생성 오류: {e}")
        return False


def insert_tb_medo(
    account_id,
    stock_code,
    stock_name,
    reserve_qty,
    take_profit_price,
    stop_loss_price,
    strategy=None,
    position_type="normal",
    loan_date=None,
    buy_datetime=None,
    verbose: bool = False,
):
    """예약 매도 정보를 등록하고 생성된 예약 ID를 반환합니다."""
    try:
        code = str(stock_code).strip().zfill(6)
        qty = int(reserve_qty)

        if not str(account_id).strip():
            raise ValueError("account_id가 비어 있습니다.")
        if len(code) != 6 or not code.isdigit():
            raise ValueError(f"잘못된 종목코드: {stock_code}")
        position_type = str(position_type or "normal").strip().lower()
        if position_type not in ("normal", "short"):
            raise ValueError("position_type은 normal 또는 short여야 합니다.")
        if position_type == "short" and not loan_date:
            raise ValueError("대주 예약에는 대출일자가 필요합니다.")
        if qty <= 0:
            raise ValueError("예약 수량은 1주 이상이어야 합니다.")
        if float(take_profit_price) <= 0 or float(stop_loss_price) < 0:
            raise ValueError("익절가는 0보다 커야 하고 손절가는 0 이상이어야 합니다.")

        if not create_tb_medo(verbose=verbose):
            return None

        sql = text("""
            INSERT INTO tb_medo (
                account_id,
                stock_code,
                stock_name,
                position_type,
                loan_date,
                buy_datetime,
                reserve_qty,
                remaining_qty,
                take_profit_price,
                stop_loss_price,
                strategy,
                status
            )
            VALUES (
                :account_id,
                :stock_code,
                :stock_name,
                :position_type,
                :loan_date,
                :buy_datetime,
                :reserve_qty,
                :remaining_qty,
                :take_profit_price,
                :stop_loss_price,
                :strategy,
                'ACTIVE'
            )
            RETURNING id
        """)

        params = {
            "account_id": str(account_id).strip(),
            "stock_code": code,
            "stock_name": str(stock_name).strip(),
            "position_type": position_type,
            "loan_date": str(loan_date).replace("-", "") if loan_date else None,
            "buy_datetime": buy_datetime,
            "reserve_qty": qty,
            "remaining_qty": qty,
            "take_profit_price": take_profit_price,
            "stop_loss_price": stop_loss_price,
            "strategy": str(strategy).strip() if strategy else None,
        }

        with engine.begin() as conn:
            reserve_id = conn.execute(sql, params).scalar()

        if verbose:
            print(f"PostgreSQL: tb_medo 예약 등록 완료 (id={reserve_id})")
        return reserve_id

    except Exception as e:
        print(f"PostgreSQL tb_medo 예약 등록 오류: {e}")
        return None


def select_tb_medo(
    active_only: bool = False,
    account_id=None,
    stock_code=None,
):
    """예약 매도 목록을 조회합니다. active_only=True이면 미완료 예약만 반환합니다."""
    where = []
    params = {}

    if active_only:
        where.append(
            "status IN ('ACTIVE', 'CANCEL_PENDING', 'STOP_CANCEL_PENDING', 'STOP_SELL_PENDING', 'ERROR')"
        )

    if account_id:
        where.append("account_id = :account_id")
        params["account_id"] = str(account_id)

    if stock_code:
        where.append("stock_code = :stock_code")
        params["stock_code"] = str(stock_code).strip().zfill(6)

    where_sql = f"WHERE {' AND '.join(where)}" if where else ""

    sql = text(f"""
        SELECT
            id,
            account_id,
            stock_code,
            stock_name,
            position_type,
            loan_date,
            buy_datetime,
            reserve_qty,
            remaining_qty,
            take_profit_price,
            stop_loss_price,
            sell_order_no,
            sell_order_nos,
            strategy,
            status,
            created_at,
            completed_at,
            completed_reason,
            next_retry_at,
            COALESCE((SELECT SUM(f.execution_quantity) FROM tb_medo_fill f WHERE f.reserve_id = tb_medo.id), 0)::INTEGER AS filled_qty,
            COALESCE((SELECT SUM(f.execution_quantity * f.execution_price) / NULLIF(SUM(f.execution_quantity), 0) FROM tb_medo_fill f WHERE f.reserve_id = tb_medo.id), 0)::NUMERIC(14, 4) AS avg_sell_price,
            COALESCE((SELECT SUM(f.execution_quantity * f.execution_price) FROM tb_medo_fill f WHERE f.reserve_id = tb_medo.id), 0)::NUMERIC(18, 2) AS sell_amount
        FROM tb_medo
        {where_sql}
        ORDER BY created_at DESC, id DESC
    """)

    try:
        if not create_tb_medo():
            return []

        with engine.connect() as conn:
            rows = conn.execute(sql, params).mappings().all()
        return [dict(row) for row in rows]

    except Exception as e:
        print(f"PostgreSQL tb_medo 조회 오류: {e}")
        return []



def insert_tb_medo_fill(
    reserve_id, execution_key, order_no, execution_date, execution_time,
    execution_quantity, execution_price, raw_data=None,
) -> bool:
    """예약에 연결된 체결 1건을 중복 없이 저장합니다."""
    try:
        if not create_tb_medo():
            return False
        qty = int(execution_quantity or 0)
        price = float(execution_price or 0)
        if qty <= 0 or price <= 0 or not str(order_no or '').strip():
            return False
        sql = text("""
            INSERT INTO tb_medo_fill (
                reserve_id, execution_key, order_no, execution_date, execution_time,
                execution_quantity, execution_price, raw_data
            ) VALUES (
                :reserve_id, :execution_key, :order_no, :execution_date, :execution_time,
                :execution_quantity, :execution_price, CAST(:raw_data AS JSONB)
            ) ON CONFLICT (reserve_id, execution_key) DO NOTHING
        """)
        params = {
            "reserve_id": int(reserve_id), "execution_key": str(execution_key),
            "order_no": str(order_no).strip(),
            "execution_date": str(execution_date or '').replace('-', '')[:8] or None,
            "execution_time": str(execution_time or '') or None,
            "execution_quantity": qty, "execution_price": price,
            "raw_data": json.dumps(raw_data or {}, ensure_ascii=False, default=str),
        }
        with engine.begin() as conn:
            result = conn.execute(sql, params)
        return result.rowcount > 0
    except Exception as e:
        print(f"PostgreSQL tb_medo_fill 저장 오류: {e}")
        return False


def select_tb_medo_fill_summary(reserve_id):
    """예약별 누적 체결수량·가중평균 매도가·매도금액을 반환합니다."""
    try:
        if not create_tb_medo():
            return {"filled_qty": 0, "avg_sell_price": 0, "sell_amount": 0}
        sql = text("""
            SELECT COALESCE(SUM(execution_quantity), 0)::INTEGER AS filled_qty,
                   COALESCE(SUM(execution_quantity * execution_price) / NULLIF(SUM(execution_quantity), 0), 0) AS avg_sell_price,
                   COALESCE(SUM(execution_quantity * execution_price), 0) AS sell_amount
            FROM tb_medo_fill WHERE reserve_id = :reserve_id
        """)
        with engine.connect() as conn:
            row = conn.execute(sql, {"reserve_id": int(reserve_id)}).mappings().first()
        return dict(row) if row else {"filled_qty": 0, "avg_sell_price": 0, "sell_amount": 0}
    except Exception as e:
        print(f"PostgreSQL tb_medo_fill 집계 오류: {e}")
        return {"filled_qty": 0, "avg_sell_price": 0, "sell_amount": 0}


def select_tb_medo_one(reserve_id):
    """예약 ID로 예약 매도 한 건을 조회합니다."""
    try:
        if not create_tb_medo():
            return None

        sql = text("""
            SELECT *
            FROM tb_medo
            WHERE id = :reserve_id
        """)

        with engine.connect() as conn:
            row = conn.execute(
                sql, {"reserve_id": int(reserve_id)}
            ).mappings().first()

        return dict(row) if row else None

    except Exception as e:
        print(f"PostgreSQL tb_medo 단건 조회 오류: {e}")
        return None


def update_tb_medo(reserve_id, **kwargs) -> bool:
    """예약 매도 정보를 갱신합니다. 전달한 컬럼만 수정합니다."""
    allowed_columns = {
        "remaining_qty",
        "buy_datetime",
        "take_profit_price",
        "stop_loss_price",
        "sell_order_no",
        "strategy",
        "status",
        "completed_at",
        "completed_reason",
        "next_retry_at",
    }

    updates = {
        key: value
        for key, value in kwargs.items()
        if key in allowed_columns
    }

    if not updates:
        return False

    set_parts = [f"{column} = :{column}" for column in updates]
    params = dict(updates)
    if updates.get("sell_order_no"):
        set_parts.append("sell_order_nos = CASE WHEN sell_order_nos @> jsonb_build_array(:history_order_no) THEN sell_order_nos ELSE sell_order_nos || jsonb_build_array(:history_order_no) END")
        params["history_order_no"] = str(updates["sell_order_no"])
    set_sql = ", ".join(set_parts)
    params["reserve_id"] = int(reserve_id)

    try:
        if not create_tb_medo():
            return False

        sql = text(f"""
            UPDATE tb_medo
            SET {set_sql}
            WHERE id = :reserve_id
        """)

        with engine.begin() as conn:
            result = conn.execute(sql, params)

        return result.rowcount > 0

    except Exception as e:
        print(f"PostgreSQL tb_medo 수정 오류: {e}")
        return False

# ============================================================
# 자동매도 테이블 (tb_period_medo)
# ============================================================

def create_tb_period_medo(verbose: bool = False) -> bool:
    """매수/대주매도 체결 건별 자동매도 예약 및 주문 상태를 저장합니다."""
    sql = """
        CREATE TABLE IF NOT EXISTS tb_period_medo (
            id BIGSERIAL PRIMARY KEY,
            account_id VARCHAR(50) NOT NULL,
            stock_code VARCHAR(6) NOT NULL,
            stock_name VARCHAR(100),
            position_type VARCHAR(20) NOT NULL DEFAULT 'normal',
            loan_date VARCHAR(8),
            source_order_no VARCHAR(30),
            execution_key VARCHAR(160) NOT NULL,
            filled_at TIMESTAMPTZ NOT NULL,
            hold_days INTEGER NOT NULL DEFAULT 0 CHECK (hold_days >= 0),
            sell_date DATE NOT NULL,
            sell_time TIME NOT NULL DEFAULT TIME '15:38:00',
            filled_qty INTEGER NOT NULL CHECK (filled_qty > 0),
            remaining_qty INTEGER NOT NULL CHECK (remaining_qty >= 0),
            sell_order_nos JSONB NOT NULL DEFAULT '[]'::jsonb,
            status VARCHAR(20) NOT NULL DEFAULT 'WAITING',
            last_order_check_at TIMESTAMPTZ,
            last_error TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            completed_at TIMESTAMPTZ,
            UNIQUE (account_id, execution_key)
        )
    """
    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            conn.execute(text("ALTER TABLE tb_period_medo ADD COLUMN IF NOT EXISTS loan_date VARCHAR(8)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_period_medo_due ON tb_period_medo (status, sell_date, sell_time)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_period_medo_account_stock ON tb_period_medo (account_id, stock_code, status)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_period_medo_source_order ON tb_period_medo (account_id, source_order_no)"))
        if verbose:
            print("PostgreSQL: tb_period_medo 테이블 준비 완료")
        return True
    except Exception as e:
        print(f"PostgreSQL tb_period_medo 생성 오류: {e}")
        return False


def insert_tb_period_medo(account_id, stock_code, execution_key, filled_at, hold_days, sell_date,
                        filled_qty, stock_name=None, position_type="normal", source_order_no=None,
                        sell_time="15:38:00", loan_date=None, verbose: bool = False):
    """체결 건 하나를 자동매도 대상으로 등록합니다. 중복 체결은 등록하지 않습니다."""
    try:
        qty, days = int(filled_qty), int(hold_days)
        if qty <= 0 or days < 0:
            raise ValueError("체결수량은 1 이상, 보유일수는 0 이상이어야 합니다.")
        if position_type not in ("normal", "loan"):
            raise ValueError("position_type은 'normal' 또는 'loan'이어야 합니다.")
        if not create_tb_period_medo(verbose=verbose):
            return None
        sql = text("""
            INSERT INTO tb_period_medo (
                account_id, stock_code, stock_name, position_type, loan_date, source_order_no,
                execution_key, filled_at, hold_days, sell_date, sell_time, filled_qty, remaining_qty
            ) VALUES (
                :account_id, :stock_code, :stock_name, :position_type, :loan_date, :source_order_no,
                :execution_key, :filled_at, :hold_days, :sell_date, :sell_time, :filled_qty, :remaining_qty
            )
            ON CONFLICT (account_id, execution_key) DO NOTHING
            RETURNING id
        """)
        params = {
            "account_id": str(account_id), "stock_code": str(stock_code).zfill(6),
            "stock_name": stock_name, "position_type": position_type,
            "loan_date": str(loan_date).replace("-", "") if loan_date else None,
            "source_order_no": str(source_order_no) if source_order_no else None,
            "execution_key": str(execution_key), "filled_at": filled_at,
            "hold_days": days, "sell_date": sell_date, "sell_time": sell_time,
            "filled_qty": qty, "remaining_qty": qty,
        }
        with engine.begin() as conn:
            return conn.execute(sql, params).scalar()
    except Exception as e:
        print(f"PostgreSQL tb_period_medo 등록 오류: {e}")
        return None


def select_tb_period_medo(status=None, account_id=None, due_only=False):
    """자동매도 예약을 조회합니다. due_only=True면 매도 예정 시각이 지난 건만 조회합니다."""
    params, where = {}, []
    if status:
        params["status"] = status
        where.append("status = :status")
    if account_id:
        params["account_id"] = str(account_id)
        where.append("account_id = :account_id")
    if due_only:
        where.append("(sell_date + sell_time) <= CURRENT_TIMESTAMP")
    where_sql = "WHERE " + " AND ".join(where) if where else ""
    sql = text(f"SELECT * FROM tb_period_medo {where_sql} ORDER BY sell_date, sell_time, id")
    try:
        if not create_tb_period_medo():
            return []
        with engine.connect() as conn:
            rows = conn.execute(sql, params).mappings().all()
        return [dict(row) for row in rows]
    except Exception as e:
        print(f"PostgreSQL tb_period_medo 조회 오류: {e}")
        return []


def update_tb_period_medo(period_medo_id, **kwargs) -> bool:
    """자동매도 수량·주문번호·상태 등을 갱신합니다."""
    allowed = {"remaining_qty", "sell_order_nos", "status", "last_order_check_at",
               "last_error", "completed_at", "sell_date", "sell_time"}
    updates = {k: v for k, v in kwargs.items() if k in allowed}
    if not updates:
        return False
    params, parts = {"period_medo_id": int(period_medo_id)}, []
    for key, value in updates.items():
        if key == "sell_order_nos" and not isinstance(value, str):
            value = json.dumps(value or [], ensure_ascii=False)
            parts.append(f"{key} = CAST(:{key} AS JSONB)")
        else:
            parts.append(f"{key} = :{key}")
        params[key] = value
    parts.append("updated_at = CURRENT_TIMESTAMP")
    try:
        if not create_tb_period_medo():
            return False
        with engine.begin() as conn:
            result = conn.execute(text(f"UPDATE tb_period_medo SET {', '.join(parts)} WHERE id = :period_medo_id"), params)
        return result.rowcount > 0
    except Exception as e:
        print(f"PostgreSQL tb_period_medo 수정 오류: {e}")
        return False



# 기간 만료 매도: 체결 전 주문 및 후속 부분체결 추적
def create_tb_period_medo_source(verbose: bool = False) -> bool:
    sql = """CREATE TABLE IF NOT EXISTS tb_period_medo_source (
        id BIGSERIAL PRIMARY KEY, account_id VARCHAR(50) NOT NULL,
        source_order_no VARCHAR(30) NOT NULL, stock_code VARCHAR(6) NOT NULL,
        stock_name VARCHAR(100), position_type VARCHAR(20) NOT NULL,
        loan_date VARCHAR(8), hold_days INTEGER NOT NULL CHECK (hold_days >= 0),
        status VARCHAR(20) NOT NULL DEFAULT 'TRACKING',
        created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(account_id, source_order_no))"""
    try:
        with engine.begin() as conn:
            conn.execute(text(sql))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_period_medo_source_status ON tb_period_medo_source(status, account_id)"))
        return True
    except Exception as e:
        print(f"기간 만료 주문 추적 테이블 오류: {e}")
        return False

def insert_tb_period_medo_source(account_id, source_order_no, stock_code, stock_name, position_type, hold_days, loan_date=None, verbose=False) -> bool:
    try:
        if int(hold_days) < 0 or position_type not in ("normal", "loan"):
            raise ValueError("기간 또는 포지션 유형이 올바르지 않습니다.")
        if not create_tb_period_medo_source(verbose): return False
        with engine.begin() as conn:
            conn.execute(text("""INSERT INTO tb_period_medo_source(account_id,source_order_no,stock_code,stock_name,position_type,loan_date,hold_days)
                VALUES(:account_id,:source_order_no,:stock_code,:stock_name,:position_type,:loan_date,:hold_days)
                ON CONFLICT(account_id,source_order_no) DO NOTHING"""), {
                "account_id":str(account_id), "source_order_no":str(source_order_no), "stock_code":str(stock_code).zfill(6),
                "stock_name":stock_name, "position_type":position_type, "loan_date":str(loan_date).replace("-","") if loan_date else None, "hold_days":int(hold_days)})
        return True
    except Exception as e:
        print(f"기간 만료 주문 추적 등록 오류: {e}")
        return False

def select_tb_period_medo_source(status="TRACKING"):
    try:
        if not create_tb_period_medo_source(): return []
        with engine.connect() as conn:
            return [dict(x) for x in conn.execute(text("SELECT * FROM tb_period_medo_source WHERE status=:status ORDER BY id"), {"status":status}).mappings().all()]
    except Exception as e:
        print(f"기간 만료 주문 추적 조회 오류: {e}")
        return []

def update_tb_period_medo_source(account_id, source_order_no, status):
    try:
        if not create_tb_period_medo_source(): return False
        with engine.begin() as conn:
            r=conn.execute(text("UPDATE tb_period_medo_source SET status=:status,updated_at=CURRENT_TIMESTAMP WHERE account_id=:account_id AND source_order_no=:order_no"), {"status":status,"account_id":str(account_id),"order_no":str(source_order_no)})
        return r.rowcount > 0
    except Exception as e:
        print(f"기간 만료 주문 추적 상태 변경 오류: {e}")
        return False
