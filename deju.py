"""한국투자증권 대주가능 종목 실시간 탐색 모듈.

router.py에서 scan_deju()를 호출하고, 반환되는 이벤트를
StreamingResponse로 deju.html에 전달합니다.

- KIS 공식 KOSPI/KOSDAQ 마스터 다운로드
- ETF, ETN, 우선주, SPAC 제외
- 선정 종목을 하나씩 CTSC2702R로 조회
- 대주가능 종목 발견 이벤트와 진행률 이벤트를 즉시 반환
- 기존 account.py의 인증 및 API 호출 기능 재사용
- 조회 전용이며 DB 및 주문 API를 사용하지 않음
"""
from __future__ import annotations

import io
import re
import time
import zipfile
from typing import Any, Iterator

import requests
import account


ACCOUNT_ID = "hantu001"
API_PATH = "/uapi/domestic-stock/v1/quotations/lendable-by-company"
TR_ID = "CTSC2702R"

MASTER_URLS = {
    "KOSPI": "https://new.real.download.dws.co.kr/common/master/kospi_code.mst.zip",
    "KOSDAQ": "https://new.real.download.dws.co.kr/common/master/kosdaq_code.mst.zip",
}
MASTER_TIMEOUT = 60
API_DELAY_SECONDS = 0.15
MAX_RETRIES = 2

# 일반 종목 조회가 끝난 뒤 추가로 조회할 종목코드
SUPPLEMENTAL_STOCK_CODES = [
    "005385", "005387", "005935", "0126Z0", "051915",
    "066575", "069500", "091160", "102110", "229200",
    "232080", "305720", "364980", "395160", "396500",
    "455850", "472150", "487240", "498400",
]


def _decode(raw: bytes) -> str:
    return raw.decode("euc-kr", errors="replace").strip()


def _is_preferred(name: str, preferred_flag: str) -> bool:
    if preferred_flag in {"1", "2"}:
        return True
    return bool(re.search(r"(?:우|우B|[1-9]우B)$", name, flags=re.IGNORECASE))


def _is_spac(name: str) -> bool:
    return bool(re.search(r"스팩|기업인수목적", name, flags=re.IGNORECASE))


def _parse_master(content: bytes, market: str) -> list[dict[str, str]]:
    """KIS 고정폭 마스터에서 종목코드와 종목정보를 추출합니다."""
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            members = archive.namelist()
            if not members:
                raise RuntimeError(f"{market} 마스터 ZIP 파일이 비어 있습니다.")
            raw = archive.read(members[0])
    except zipfile.BadZipFile:
        raw = content

    result: list[dict[str, str]] = []
    seen: set[str] = set()

    for line in raw.splitlines():
        if len(line) < 63:
            continue

        raw_code = _decode(line[0:9])
        code = raw_code[-6:] if len(raw_code) >= 6 else raw_code
        name = _decode(line[21:61])
        group_code = _decode(line[61:63]).upper()
        preferred_flag = _decode(line[141:142]) if len(line) >= 142 else ""

        if len(code) != 6 or not code.isdigit() or not name or code in seen:
            continue

        seen.add(code)
        result.append({
            "code": code,
            "name": name,
            "market": market,
            "group_code": group_code,
            "preferred_flag": preferred_flag,
        })

    if not result:
        raise RuntimeError(f"{market} 마스터파일에서 종목을 추출하지 못했습니다.")
    return result


def load_target_symbols() -> list[dict[str, str]]:
    """양 시장 종목을 합친 뒤 ETF·ETN·우선주·SPAC을 제외합니다."""
    symbols: dict[str, dict[str, str]] = {}

    with requests.Session() as session:
        session.headers.update({"User-Agent": "Mozilla/5.0"})
        for market, url in MASTER_URLS.items():
            response = session.get(url, timeout=MASTER_TIMEOUT)
            response.raise_for_status()
            for item in _parse_master(response.content, market):
                symbols.setdefault(item["code"], item)

    targets: list[dict[str, str]] = []
    for item in symbols.values():
        name = item["name"]
        group = item["group_code"]

        if group in {"EF", "FE"}:  # ETF
            continue
        if group == "EN" or re.search(r"ETN", name, flags=re.IGNORECASE):
            continue
        if _is_preferred(name, item["preferred_flag"]):
            continue
        if _is_spac(name):
            continue

        targets.append(item)

    targets.sort(key=lambda item: item["code"])
    if not targets:
        raise RuntimeError("제외 조건 적용 후 조회할 종목이 없습니다.")
    return targets


def _output_rows(data: dict[str, Any]) -> list[dict[str, Any]]:
    rows = data.get("output1") or []
    if isinstance(rows, dict):
        rows = [rows]
    return [row for row in rows if isinstance(row, dict)]


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _to_int(value: Any) -> int:
    try:
        return int(float(str(value or "0").replace(",", "").strip()))
    except (TypeError, ValueError):
        return 0


def _query_one(stock_code: str) -> list[dict[str, Any]]:
    """종목코드 한 개의 대주가능 여부를 조회합니다."""
    params = {
        "EXCG_DVSN_CD": "00",
        "PDNO": stock_code,
        "THCO_STLN_PSBL_YN": "Y",
        "INQR_DVSN_1": "0",
        "CTX_AREA_FK200": "",
        "CTX_AREA_NK100": "",
    }

    last_error: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            data, _ = account._kis_rest(
                ACCOUNT_ID,
                "GET",
                API_PATH,
                TR_ID,
                params=params,
            )
            if str(data.get("rt_cd", "0")).strip() != "0":
                raise RuntimeError(
                    f"rt_cd={data.get('rt_cd')} "
                    f"msg_cd={data.get('msg_cd')} msg1={data.get('msg1')}"
                )
            return _output_rows(data)
        except Exception as exc:
            last_error = exc
            if attempt < MAX_RETRIES:
                time.sleep(float(attempt))

    raise RuntimeError(str(last_error))


def _remaining_minutes(seconds: float) -> int:
    return max(0, round(seconds / 60))


def scan_deju() -> Iterator[dict[str, Any]]:
    """일반 종목 조회 후 하드코딩된 추가 종목코드도 순차 조회합니다."""
    try:
        targets = load_target_symbols()
    except Exception as exc:
        yield {
            "type": "error",
            "message": f"종목 마스터 조회 실패: {type(exc).__name__}: {exc}",
        }
        return

    total = len(targets) + len(SUPPLEMENTAL_STOCK_CODES)
    completed = 0
    found_count = 0
    failed_count = 0
    started_at = time.monotonic()

    def progress_event():
        elapsed = time.monotonic() - started_at
        average_seconds = elapsed / completed if completed else 0
        eta_seconds = average_seconds * (total - completed)
        return {
            "type": "progress",
            "completed": completed,
            "total": total,
            "percent": round(completed / total * 100, 1) if total else 100.0,
            "found": found_count,
            "failed": failed_count,
            "remaining_minutes": _remaining_minutes(eta_seconds),
        }

    # 1. 기존 필터를 통과한 일반 종목
    for symbol in targets:
        stock_code = symbol["code"]
        stock_name = symbol["name"]
        try:
            rows = _query_one(stock_code)
            for row in rows:
                if _text(row.get("psbl_yn")).upper() != "Y":
                    continue
                found_count += 1
                yield {
                    "type": "found",
                    "count": found_count,
                    "stock_code": _text(row.get("pdno")) or stock_code,
                    "stock_name": _text(row.get("prdt_name")) or stock_name,
                    "market": symbol["market"],
                    "available_qty": _to_int(row.get("trad_psbl_qty2")),
                    "limit_qty": _to_int(row.get("lmt_qty1")),
                    "used_qty": _to_int(row.get("use_qty1")),
                }
        except Exception:
            failed_count += 1

        completed += 1
        yield progress_event()
        if completed < total:
            time.sleep(API_DELAY_SECONDS)

    # 2. 기존 필터에서 제외된 19개 코드를 마지막에 별도 조회
    for stock_code in SUPPLEMENTAL_STOCK_CODES:
        try:
            rows = _query_one(stock_code)
            for row in rows:
                if _text(row.get("psbl_yn")).upper() != "Y":
                    continue
                found_count += 1
                yield {
                    "type": "found",
                    "count": found_count,
                    "stock_code": _text(row.get("pdno")) or stock_code,
                    "stock_name": _text(row.get("prdt_name")) or stock_code,
                    "market": "기타",
                    "available_qty": _to_int(row.get("trad_psbl_qty2")),
                    "limit_qty": _to_int(row.get("lmt_qty1")),
                    "used_qty": _to_int(row.get("use_qty1")),
                }
        except Exception:
            failed_count += 1

        completed += 1
        yield progress_event()
        if completed < total:
            time.sleep(API_DELAY_SECONDS)

    yield {
        "type": "complete",
        "completed": completed,
        "total": total,
        "found": found_count,
        "failed": failed_count,
        "elapsed_seconds": round(time.monotonic() - started_at, 1),
    }
