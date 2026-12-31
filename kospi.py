"""
코스피 분석 화면 데이터 조회 모듈.

- DB에 저장된 데이터만 조회합니다.
- 외부 API 호출 및 DB 저장을 수행하지 않습니다.
- 기존 db.py의 조회 함수를 그대로 사용합니다.
"""

from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any

import db


KOSPI_CODE = "코스피"
NASDAQ_CODE = "나스닥"

KODEX_200_CODE = "069500"
KODEX_INVERSE_CODE = "114800"

DEFAULT_DAYS = 500
MAX_DAYS = 500


def _normalize_days(days: int = DEFAULT_DAYS) -> int:
    """조회 일수를 1~500 범위로 제한합니다."""
    try:
        value = int(days)
    except (TypeError, ValueError):
        raise ValueError("조회 일수는 정수여야 합니다.")

    if not 1 <= value <= MAX_DAYS:
        raise ValueError(f"조회 일수는 1~{MAX_DAYS} 사이여야 합니다.")
    return value


def _clean_value(value: Any) -> Any:
    """JSON 응답에 적합하도록 날짜와 비정상 숫자를 정리합니다."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    return value


def _clean_rows(rows: list[dict] | None) -> list[dict]:
    cleaned = []
    for row in rows or []:
        cleaned.append({key: _clean_value(value) for key, value in dict(row).items()})
    return cleaned


def get_jisu_data(code: str, days: int = DEFAULT_DAYS) -> list[dict]:
    """tb_jisu에서 특정 지수의 최근 일봉 데이터를 조회합니다."""
    limit = _normalize_days(days)
    rows = db.select_tb_jisu(code=str(code).strip(), limit=limit)
    return _clean_rows(rows)


def get_ilbong_data(code: str, days: int = DEFAULT_DAYS) -> list[dict]:
    """tb_ilbong에서 특정 종목의 최근 일봉 및 거래량 데이터를 조회합니다."""
    limit = _normalize_days(days)
    rows = db.select_tb_ilbong(code=str(code).strip().zfill(6), limit=limit)
    return _clean_rows(rows)


def get_kospi_data(days: int = DEFAULT_DAYS) -> list[dict]:
    """코스피 일봉·기술지표·투자자 수급 데이터."""
    return get_jisu_data(KOSPI_CODE, days)


def get_nasdaq_data(days: int = DEFAULT_DAYS) -> list[dict]:
    """tb_jisu에 저장된 나스닥 일봉 데이터."""
    return get_jisu_data(NASDAQ_CODE, days)


def get_kodex_200_data(days: int = DEFAULT_DAYS) -> list[dict]:
    """KODEX 200(069500) 일봉 및 거래량."""
    return get_ilbong_data(KODEX_200_CODE, days)


def get_kodex_inverse_data(days: int = DEFAULT_DAYS) -> list[dict]:
    """KODEX 인버스(114800) 일봉 및 거래량."""
    return get_ilbong_data(KODEX_INVERSE_CODE, days)


def get_kospi_page_data(days: int = DEFAULT_DAYS) -> dict:
    """
    kospi.html에서 사용할 전체 데이터를 반환합니다.

    kospi에는 차트용 일봉·지표·수급 필드가 포함됩니다.
    foreign_table은 동일한 코스피 조회 결과를 최신 날짜부터 정렬해
    표에 표시할 수 있도록 제공합니다.
    """
    limit = _normalize_days(days)

    kospi = get_kospi_data(limit)

    foreign_table = []
    for row in reversed(kospi):
        foreign_table.append({
            "date": row.get("date"),
            "close": row.get("close"),
            "rsi14": row.get("rsi14"),
            "외국인": row.get("외국인"),
            "기관": row.get("기관"),
            "개인": row.get("개인"),
        })

    kodex_200 = get_kodex_200_data(limit)
    kodex_inverse = get_kodex_inverse_data(limit)
    nasdaq = get_nasdaq_data(limit)

    return {
        "days": limit,
        "kospi": kospi,
        "foreign_table": foreign_table,
        "kodex_200": kodex_200,
        "kodex_inverse": kodex_inverse,
        "nasdaq": nasdaq,
        "counts": {
            "kospi": len(kospi),
            "kodex_200": len(kodex_200),
            "kodex_inverse": len(kodex_inverse),
            "nasdaq": len(nasdaq),
        },
    }
