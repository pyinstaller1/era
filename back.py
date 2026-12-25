# back.py

import db_back


# ============================================================
# MACD 백테스트
# ============================================================

def back_macd(base_date: str, mode: str = "buy") -> list[dict]:
    """
    기준일 당시 MACD 전략에 해당하는 종목 조회

    base_date : 기준일 (YYYYMMDD)
    mode      : buy / sell / etc
    """

    if not base_date.isdigit() or len(base_date) != 8:
        raise ValueError("기준일은 YYYYMMDD 형식으로 입력하세요.")

    if mode not in ("buy", "sell", "etc"):
        raise ValueError("잘못된 MACD 검색 조건입니다.")

    return db_back.select_back_macd(
        base_date=base_date,
        mode=mode
    )
