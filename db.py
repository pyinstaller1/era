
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
DB_NAME = "db_ls"

# ============================================================
# 데이터베이스 존재 여부 확인 및 자동 생성
# ============================================================

ADMIN_URL = URL.create(
    drivername="postgresql+psycopg2",
    username=DB_USER,
    password=DB_PASSWORD,
    host=DB_HOST,
    port=DB_PORT,
    database="postgres"
)

admin_engine = create_engine(ADMIN_URL, isolation_level="AUTOCOMMIT", future=True)

with admin_engine.connect() as conn:
    db_info = conn.execute(
        text("SELECT pg_encoding_to_char(encoding) FROM pg_database WHERE datname = :name"),
        {"name": DB_NAME}
    ).fetchone()

    if db_info is None:
        conn.execute(text(f'CREATE DATABASE "{DB_NAME}" WITH ENCODING \'UTF8\' TEMPLATE template0'))
        print(f"PostgreSQL 데이터베이스 생성 완료: {DB_NAME} (UTF8)")

    elif db_info[0].upper() != "UTF8":
        raise RuntimeError(f"{DB_NAME} 데이터베이스 인코딩이 {db_info[0]}입니다. UTF8 데이터베이스가 필요합니다.")

admin_engine.dispose()

# ============================================================
# 데이터베이스 연결
# ============================================================

DATABASE_URL = URL.create(
    drivername="postgresql+psycopg2",
    username=DB_USER,
    password=DB_PASSWORD,
    host=DB_HOST,
    port=DB_PORT,
    database=DB_NAME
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

    sql += ' ORDER BY "코드"'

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
    """tb_kospi의 종목 코드 목록을 반환합니다."""

    try:
        with engine.connect() as conn:
            rows = conn.execute(text('SELECT "코드" FROM tb_kospi ORDER BY "코드"')).fetchall()
            return [row[0] for row in rows]

    except Exception as e:
        print(f"PostgreSQL 종목 코드 조회 오류: {e}")
        return []


# ============================================================
# 종목 코드 및 종목명 조회
# ============================================================

def select_tb_kospi_name(shcode=None):
    """종목 코드와 종목명을 반환합니다."""

    sql = 'SELECT "코드", "종목명" FROM tb_kospi'
    params = {}

    if shcode:
        sql += ' WHERE "코드" = :code'
        params["code"] = str(shcode).zfill(6)

    sql += ' ORDER BY "코드"'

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

def create_tb_ilbong() -> bool:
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

        print("PostgreSQL: tb_ilbong 테이블 준비 완료")
        return True

    except Exception as e:
        print(f"PostgreSQL tb_ilbong 생성 오류: {e}")
        return False


# ============================================================
# 일봉 데이터 저장 및 갱신
# ============================================================

def insert_tb_ilbong(ilbong_list) -> bool:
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

        if not create_tb_ilbong():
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
