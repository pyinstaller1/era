# db_back.py

from sqlalchemy import text
from db import engine


# ============================================================
# 백테스트 MACD 종목 조회
# ============================================================
def select_back_macd(base_date: str, mode: str = "buy") -> list[dict]:

    if mode == "sell":
        cond = "prev_macd >= prev_macd9 AND curr_macd < curr_macd9"
        day_cond = """NOT EXISTS (
            SELECT 1
            FROM ranked r1
            JOIN ranked r2
              ON r1.code = r2.code
             AND r2.rn = r1.rn + 1
            WHERE r1.code = p.code
              AND r1.rn <= 10
              AND r1.macd >= r1.macd9
              AND r2.macd < r2.macd9
        )"""

    elif mode == "etc":
        cond = """NOT (
            (prev_macd <= prev_macd9 AND curr_macd > curr_macd9)
            OR
            (prev_macd >= prev_macd9 AND curr_macd < curr_macd9)
        )"""
        day_cond = "TRUE"

    else:
        cond = "prev_macd <= prev_macd9 AND curr_macd > curr_macd9"
        day_cond = """NOT EXISTS (
            SELECT 1
            FROM ranked r1
            JOIN ranked r2
              ON r1.code = r2.code
             AND r2.rn = r1.rn + 1
            WHERE r1.code = p.code
              AND r1.rn <= 10
              AND r1.macd < r1.macd9
              AND r2.macd >= r2.macd9
        )"""

    sql = text(f"""
        WITH ranked AS (
            SELECT
                LPAD(CAST(i.code AS TEXT), 6, '0') AS code,
                i.date,
                i.close,
                i.macd,
                i.macd9,
                ROW_NUMBER() OVER (
                    PARTITION BY i.code
                    ORDER BY i.date DESC
                ) AS rn
            FROM tb_ilbong i
            WHERE i.date <= TO_DATE(:base_date, 'YYYYMMDD')
              AND i.macd IS NOT NULL
              AND i.macd9 IS NOT NULL
        ),
        pivoted AS (
            SELECT
                code,
                MAX(CASE WHEN rn = 1 THEN macd END) AS curr_macd,
                MAX(CASE WHEN rn = 1 THEN macd9 END) AS curr_macd9,
                MAX(CASE WHEN rn = 2 THEN macd END) AS prev_macd,
                MAX(CASE WHEN rn = 2 THEN macd9 END) AS prev_macd9,
                MAX(CASE WHEN rn = 1 THEN close END) AS close
            FROM ranked
            WHERE rn <= 2
            GROUP BY code
        )
        SELECT
            p.code,
            COALESCE(k."종목명", p.code) AS name,
            p.close,
            p.curr_macd,
            p.curr_macd9,
            p.prev_macd,
            p.prev_macd9,
            entry.open AS entry_price,
            entry.date AS entry_date,
            hit.date AS hit_date,
            CASE
                WHEN hit.date IS NULL THEN NULL
                WHEN :mode = 'sell' AND hit.high >= entry.open * 1.05
                    THEN GREATEST(hit.open, entry.open * 1.05)
                WHEN :mode = 'sell' AND hit.low <= entry.open * 0.95
                    THEN LEAST(hit.open, entry.open * 0.95)
                WHEN :mode <> 'sell' AND hit.low <= entry.open * 0.95
                    THEN LEAST(hit.open, entry.open * 0.95)
                WHEN :mode <> 'sell' AND hit.high >= entry.open * 1.05
                    THEN GREATEST(hit.open, entry.open * 1.05)
                ELSE NULL
            END AS exit_price,
            CASE
                WHEN hit.date IS NULL OR entry.open IS NULL THEN NULL
                WHEN :mode = 'sell' AND hit.high >= entry.open * 1.05
                    THEN (GREATEST(hit.open, entry.open * 1.05) / entry.open - 1) * 100
                WHEN :mode = 'sell' AND hit.low <= entry.open * 0.95
                    THEN (1 - LEAST(hit.open, entry.open * 0.95) / entry.open) * 100
                WHEN :mode <> 'sell' AND hit.low <= entry.open * 0.95
                    THEN (LEAST(hit.open, entry.open * 0.95) / entry.open - 1) * 100
                WHEN :mode <> 'sell' AND hit.high >= entry.open * 1.05
                    THEN (GREATEST(hit.open, entry.open * 1.05) / entry.open - 1) * 100
                ELSE NULL
            END AS return_pct,
            CASE
                WHEN entry.date IS NULL THEN 'pending'
                WHEN hit.date IS NULL THEN 'pending'
                WHEN :mode = 'sell' AND hit.high >= entry.open * 1.05 THEN 'loss'
                WHEN :mode = 'sell' AND hit.low <= entry.open * 0.95 THEN 'profit'
                WHEN :mode <> 'sell' AND hit.low <= entry.open * 0.95 THEN 'loss'
                WHEN :mode <> 'sell' AND hit.high >= entry.open * 1.05 THEN 'profit'
                ELSE 'pending'
            END AS trade_result
        FROM pivoted p
        LEFT JOIN tb_kospi k
          ON LPAD(CAST(k."코드" AS TEXT), 6, '0') = p.code
        LEFT JOIN LATERAL (
            SELECT i.date, i.open
            FROM tb_ilbong i
            WHERE LPAD(CAST(i.code AS TEXT), 6, '0') = p.code
              AND i.date > TO_DATE(:base_date, 'YYYYMMDD')
              AND i.open IS NOT NULL
            ORDER BY i.date ASC
            LIMIT 1
        ) entry ON TRUE
        LEFT JOIN LATERAL (
            SELECT i.date, i.open, i.high, i.low
            FROM tb_ilbong i
            WHERE LPAD(CAST(i.code AS TEXT), 6, '0') = p.code
              AND entry.date IS NOT NULL
              AND i.date > entry.date
              AND i.high IS NOT NULL
              AND i.low IS NOT NULL
              AND (
                    i.high >= entry.open * 1.05
                 OR i.low <= entry.open * 0.95
              )
            ORDER BY i.date ASC
            LIMIT 1
        ) hit ON TRUE
        WHERE p.prev_macd IS NOT NULL
          AND p.curr_macd IS NOT NULL
          AND ({cond})
          AND ({day_cond})
        ORDER BY COALESCE(k."순위", 999999), p.code
    """)

    with engine.connect() as conn:
        return [
            dict(r)
            for r in conn.execute(
                sql, {"base_date": base_date, "mode": mode}
            ).mappings().all()
        ]


# ============================================================
# 기준일 및 이전 MACD 차트 데이터
# ============================================================
def select_back_macd_series(
    code: str,
    base_date: str,
    limit_days: int | None = None
) -> list[dict]:

    sql = text("""
        SELECT
            date,
            macd,
            macd9
        FROM tb_ilbong
        WHERE code = :code
          AND date <= TO_DATE(:base_date, 'YYYYMMDD')
          AND macd IS NOT NULL
          AND macd9 IS NOT NULL
        ORDER BY date DESC
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "code": str(code).zfill(6),
                "base_date": base_date,
            }
        ).mappings().all()

    return [dict(r) for r in reversed(rows)]


# ============================================================
# 기준일 및 이전 일봉 차트 데이터
# ============================================================
def select_back_ilbong_series(
    code: str,
    base_date: str,
    limit_days: int | None = None
) -> list[dict]:

    sql = text("""
        SELECT
            date,
            open,
            high,
            low,
            close,
            volume
        FROM tb_ilbong
        WHERE code = :code
          AND date <= TO_DATE(:base_date, 'YYYYMMDD')
        ORDER BY date DESC
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "code": str(code).zfill(6),
                "base_date": base_date,
            }
        ).mappings().all()

    return [dict(r) for r in reversed(rows)]













# ============================================================
# 진입일 이후 일봉 차트 데이터 (익절/손절 표시용)
# ============================================================
def select_back_forward_ilbong_series(
    code: str,
    entry_date,
    limit_days: int | None = None
) -> list[dict]:

    sql = text("""
        SELECT
            date,
            open,
            high,
            low,
            close,
            volume
        FROM tb_ilbong
        WHERE code = :code
          AND date >= :entry_date
        ORDER BY date ASC
    """)

    with engine.connect() as conn:
        rows = conn.execute(
            sql,
            {
                "code": str(code).zfill(6),
                "entry_date": entry_date,
            }
        ).mappings().all()

    return [dict(r) for r in rows]


# ============================================================
# 현재까지 저장된 전체 MACD 차트 데이터
# ============================================================
def select_current_back_macd_series(code: str) -> list[dict]:
    sql = text("""
        SELECT date, macd, macd9
        FROM tb_ilbong
        WHERE LPAD(CAST(code AS TEXT), 6, '0') = :code
          AND macd IS NOT NULL
          AND macd9 IS NOT NULL
        ORDER BY date ASC
    """)
    with engine.connect() as conn:
        rows = conn.execute(
            sql, {"code": str(code).zfill(6)}
        ).mappings().all()
    return [dict(r) for r in rows]
