import json
from typing import Iterable, Optional
from sqlalchemy import text
import db


def add_comma(val):
    if val is None:
        return None
    try:
        cleaned = str(val).replace(",", "").strip()
        if not cleaned or cleaned.lower() == "nan":
            return val
        return format(int(float(cleaned)), ",")
    except (ValueError, TypeError):
        return val


def format_rate(val) -> str:
    if val is None:
        return "0.00%"
    s = str(val).strip()
    if not s or s.lower() == "nan":
        return "0.00%"
    has_pct = s.endswith("%")
    num_str = s[:-1].replace(",", "").strip() if has_pct else s.replace(",", "").strip()
    try:
        num = float(num_str)
        sign = "+" if num > 0 else ""
        return f"{sign}{num:.2f}%"
    except ValueError:
        return s if has_pct else f"{s}%"


def clean_rsi(val):
    if val is None:
        return None
    try:
        s = str(val).strip().lower()
        if not s or s == "nan":
            return None
        num = float(s)
        return int(num) if num.is_integer() else round(num, 1)
    except (ValueError, TypeError):
        return None


def get_kospi_stocks() -> list[dict]:
    """코스피 종목 목록 조회"""
    sql = text("""
        SELECT "코드" AS code, "종목명" AS name, "현재가" AS price, "등락률" AS rate, "시가총액" AS cap
        FROM tb_kospi
        WHERE "코드" IS NOT NULL AND "종목명" IS NOT NULL
        ORDER BY "코드" ASC
    """)
    try:
        with db.engine.connect() as conn:
            rows = conn.execute(sql).mappings().all()
        return [
            {
                "code": str(r["code"]).strip(),
                "name": str(r["name"]).strip(),
                "price": add_comma(r["price"]) or "0",
                "rate": format_rate(r["rate"]),
                "cap": add_comma(r["cap"]) or "0",
            }
            for r in rows
        ]
    except Exception as exc:
        print(f"코스피 목록 조회 오류: {exc}")
        return []


def get_gwansim_groups() -> list[dict]:
    """관심그룹 목록 조회"""
    db.create_tb_gwansim()
    rows = db.select_tb_gwansim_group()
    return [
        {
            "id": int(r[0]),
            "name": str(r[1]),
            "order_no": int(r[2]) if len(r) > 2 and r[2] is not None else 0,
        }
        for r in rows
    ]


def get_gwansim_stocks(group_id: int) -> list[dict]:
    """특정 관심그룹의 종목 목록 조회 및 화면 표시용 가공"""
    rows = db.select_tb_gwansim_stock(int(group_id))
    stocks = []
    for r in rows:
        code = str(r[0] or "").strip()
        if not code:
            continue
        stocks.append({
            "shcode": code,
            "hname": str(r[1] or "").strip(),
            "price": add_comma(r[2]) or "0",
            "rate": format_rate(r[3]),
            "cap": add_comma(r[4]) or "0",
            "rsi": clean_rsi(r[5]),
        })
    return stocks


def get_gwansim_groups_data() -> list[dict]:
    """화면/API용 관심그룹 + 종목 목록 조립"""
    groups = get_gwansim_groups()
    result = []
    for g in groups:
        stocks = get_gwansim_stocks(g["id"])
        result.append({
            "id": g["id"],
            "name": g["name"],
            "stocks": stocks,
            "count": len(stocks),
        })
    return result


def add_gwansim_group(group_name: str, codes: Optional[Iterable[str]] = None) -> Optional[int]:
    """관심그룹 추가 (종목 코드 리스트가 있으면 함께 일괄 추가)"""
    name = (group_name or "").strip()
    if not name:
        return None
    if codes:
        clean_codes = [str(c).strip() for c in codes if c and str(c).strip()]
        if not clean_codes:
            return None
        return db.insert_tb_gwansim_group_st(name, clean_codes)
    return db.insert_tb_gwansim_group(name)


def delete_gwansim_group(group_id: int) -> bool:
    """관심그룹 삭제"""
    fn = getattr(db, "delete_tb_gwansim_group", None) or getattr(db, "delete_gwansim_group", None)
    if not callable(fn):
        raise AttributeError("db 모듈에 그룹 삭제 함수가 없습니다.")
    return bool(fn(int(group_id)))


def update_gwansim_group_order(group_ids) -> bool:
    """관심그룹 순서 변경"""
    if isinstance(group_ids, str):
        group_ids = json.loads(group_ids)
    id_list = [int(gid) for gid in (group_ids or [])]
    if not id_list:
        return False
    return db.update_gwansim_group_order(id_list)


def add_gwansim_stock(group_id: int, code: str) -> bool:
    """관심그룹에 종목 추가"""
    shcode = str(code or "").strip()
    if not shcode:
        return False
    return db.insert_tb_gwansim_stock(int(group_id), shcode)


def delete_gwansim_stock(group_id: int, shcode: str) -> bool:
    """관심그룹에서 종목 삭제"""
    code = str(shcode or "").strip()
    if not code:
        return False
    fn = getattr(db, "delete_tb_gwansim_stock", None) or getattr(db, "delete_gwansim_stock", None)
    if not callable(fn):
        raise AttributeError("db 모듈에 종목 삭제 함수가 없습니다.")
    return bool(fn(int(group_id), code))


def update_gwansim_stock_order(group_id: int, shcodes) -> bool:
    """관심그룹 내 종목 순서 변경"""
    if isinstance(shcodes, str):
        shcodes = json.loads(shcodes)
    code_list = [str(c).strip() for c in (shcodes or []) if c and str(c).strip()]
    if not code_list:
        return False
    return db.update_gwansim_stock_order(int(group_id), code_list)
