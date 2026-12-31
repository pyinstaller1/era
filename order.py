"""체결내역 누적 관리 모듈.

- account.py의 기존 한국투자증권 계좌/API 조회 기능을 재사용합니다.
- db.py의 기존 tb_order 생성/저장/조회 함수를 그대로 사용합니다.
- 완료 체결 행만 처리하며, 부분 체결도 체결수량이 있으면 독립 행으로 저장합니다.
- 미체결 주문은 저장하지 않습니다.
- 신규 주문/정정/취소 기능은 포함하지 않습니다.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from typing import Any

import account
import db


PERIOD_DAYS = {
    "당일": 0,
    "한달": 30,
    "1년": 365,
    "5년": 365 * 5,
}


def _date_text(value: str | date | None, default: date) -> str:
    if value is None:
        return default.strftime("%Y-%m-%d")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    parsed = datetime.strptime(str(value), "%Y-%m-%d").date()
    return parsed.strftime("%Y-%m-%d")


def _is_completed_fill(row: dict[str, Any]) -> bool:
    """체결수량이 있는 체결 행만 통과시킵니다.

    부분 체결은 미체결 잔량이 남아 있어도 실제 체결분이므로 포함합니다.
    """
    try:
        return float(row.get("execution_quantity") or 0) > 0
    except (TypeError, ValueError):
        return False


def _to_storage_row(row: dict[str, Any]) -> dict[str, Any]:
    """account.py의 공통 체결 형식을 tb_order 원본 JSON 저장 형식으로 변환.

    db.insert_tb_order()가 ord_dt를 기준으로 날짜 컬럼을 채우므로 ord_dt를
    포함합니다. 나머지 체결 필드는 조회 화면에서 사용할 수 있도록 보존합니다.
    """
    saved = dict(row)
    saved["ord_dt"] = str(row.get("order_date") or "").replace("-", "")
    return saved


def _from_storage_row(record: dict[str, Any]) -> dict[str, Any] | None:
    raw = record.get("raw_data")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError, json.JSONDecodeError):
            return None
    if not isinstance(raw, dict):
        return None

    # 현재 tb_order에는 account.py가 정규화한 공통 필드가 저장됩니다.
    # 과거에 KIS 원본 필드가 저장된 데이터도 읽을 수 있도록 분기합니다.
    if "execution_quantity" in raw:
        item = dict(raw)
    else:
        item = account._normalize_order(raw)

    item["id"] = record.get("id")
    item["account_id"] = record.get("account_id")
    item["saved_at"] = record.get("saved_at")
    return item


def get_account_list() -> list[dict[str, str]]:
    """계좌 선택 콤보박스용 목록. account.py의 기존 함수를 재사용합니다."""
    return account.get_account_list()


def sync_account_orders(
    account_id: str,
    start_date: str | date | None = None,
    end_date: str | date | None = None,
) -> dict[str, Any]:
    """선택 계좌의 완료 체결내역을 조회해 tb_order에 누적 저장합니다.

    API 조회 실패 시 DB에 임의 데이터를 저장하지 않습니다.
    같은 체결 행은 db.py의 (account_id, raw_hash) UNIQUE 제약으로 중복을 막습니다.
    """
    today = date.today()
    end_text = _date_text(end_date, today)
    start_text = _date_text(start_date, today - timedelta(days=365 * 5))

    if start_text > end_text:
        return {
            "success": False,
            "account_id": account_id,
            "fetched_count": 0,
            "saved": False,
            "error": "시작일은 종료일보다 늦을 수 없습니다.",
        }

    # 기간 시작 전 FIFO 원가/대주 잔량 복원을 위해 1년의 선행 체결 이력도 함께 동기화합니다.
    history_start = (datetime.strptime(start_text, "%Y-%m-%d").date() - timedelta(days=365)).strftime("%Y-%m-%d")
    result = account.get_account_orders(account_id, history_start, end_text)
    if not result.get("success"):
        return {
            "success": False,
            "account_id": account_id,
            "fetched_count": 0,
            "saved": False,
            "error": result.get("error") or "체결내역 API 조회에 실패했습니다.",
        }

    # CCLD_DVSN='01'로 조회한 filled 목록에서 실제 체결수량이 있는 행만 저장.
    # 미체결 잔량이 남은 부분 체결도 execution_quantity가 있으면 포함합니다.
    filled = [
        row for row in (result.get("filled") or [])
        if isinstance(row, dict) and _is_completed_fill(row)
    ]
    storage_rows = [_to_storage_row(row) for row in filled]

    if storage_rows:
        saved = db.insert_tb_order(account_id, storage_rows, verbose=False)
        if not saved:
            return {
                "success": False,
                "account_id": account_id,
                "fetched_count": len(filled),
                "saved": False,
                "error": "체결내역 DB 저장에 실패했습니다.",
            }

    return {
        "success": True,
        "account_id": account_id,
        "start_date": start_text,
        "end_date": end_text,
        "fetched_count": len(filled),
        "saved": True,
        "error": None,
    }


def select_account_orders(
    account_id: str,
    start_date: str | date | None = None,
    end_date: str | date | None = None,
) -> list[dict[str, Any]]:
    """tb_order에 누적된 계좌별 체결내역을 기간 조건으로 조회합니다."""
    start_text = _date_text(start_date, date(1900, 1, 1)) if start_date else None
    end_text = _date_text(end_date, date.today()) if end_date else None

    records = db.select_tb_order(account_id, start_text, end_text)
    orders = []
    seen = set()
    for record in records:
        item = _from_storage_row(record)
        if not item or not _is_completed_fill(item):
            continue

        # 매수·매도·대주매도·대주상환 모두 체결번호를 공통 식별자로 사용합니다.
        side_text = str(item.get("side") or "").strip().zfill(2)
        execution_no = str(item.get("execution_no") or "").strip()
        if execution_no:
            duplicate_key = (
                "FILL", str(item.get("order_date") or ""),
                str(item.get("order_branch") or ""), execution_no,
                str(item.get("stock_code") or ""), side_text,
            )
        else:
            # 체결번호가 API 응답에 없으면 실제 체결번호 기반 식별을 보장할 수 없습니다.
            # 서로 다른 체결을 주문번호만으로 합치지 않도록 체결 속성 복합키를 사용합니다.
            duplicate_key = (
                "FILL-FALLBACK", str(item.get("order_date") or ""),
                str(item.get("execution_time") or item.get("order_time") or ""),
                str(item.get("order_branch") or ""), str(item.get("order_no") or ""),
                str(item.get("stock_code") or ""), side_text,
                str(item.get("execution_price") or ""),
                str(item.get("execution_quantity") or ""),
                str(item.get("execution_amount") or ""),
            )
        if duplicate_key in seen:
            continue
        seen.add(duplicate_key)
        orders.append(item)

    orders.sort(
        key=lambda x: (
            str(x.get("order_date") or ""),
            str(x.get("execution_time") or x.get("order_time") or ""),
            str(x.get("order_no") or ""),
        ),
        reverse=True,
    )
    return orders



def add_order_realized_details(orders: list[dict[str, Any]], reservations: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """일반 매도와 대주매수(상환)의 체결 행별 FIFO 실현손익을 계산합니다.

    부분 매도/부분 상환은 해당 체결수량만 FIFO 잔량에서 차감합니다.
    매수·대주매도 행에는 실현손익을 표시하지 않습니다.
    """
    from decimal import Decimal

    fee_rate = account.KIS_ONLINE_FEE_RATE
    buy_lots: dict[str, list[dict[str, Any]]] = {}
    short_lots: dict[str, list[dict[str, Any]]] = {}

    def _datetime_key(value: Any) -> str:
        return "".join(ch for ch in str(value or "") if ch.isdigit())[:14]

    def _parse_trade_datetime(value: Any, time_value: Any = None) -> datetime | None:
        """KIS 정규화 필드의 날짜/시간 표기 차이를 흡수해 체결시각을 파싱."""
        if isinstance(value, datetime):
            if time_value is None or str(time_value).strip() == "":
                return value
            date_part = value.strftime("%Y-%m-%d")
        else:
            raw = str(value or "").strip()
            if not raw:
                return None
            # 이미 날짜와 시간이 함께 들어온 경우 우선 그대로 해석
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y%m%d%H%M%S", "%Y%m%d%H%M"):
                try:
                    return datetime.strptime(raw[:19], fmt)
                except ValueError:
                    pass
            digits = "".join(ch for ch in raw if ch.isdigit())
            if len(digits) < 8:
                return None
            date_part = f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"

        clock_raw = str(time_value or "").strip()
        clock_digits = "".join(ch for ch in clock_raw if ch.isdigit())
        if not clock_digits:
            return None
        # HHMM, HHMMSS 및 H:MM 표기를 모두 처리
        if ":" in clock_raw:
            parts = clock_raw.split(":")
            try:
                hour = int(parts[0]); minute = int(parts[1]); second = int(parts[2][:2]) if len(parts) > 2 else 0
            except (ValueError, IndexError):
                return None
        else:
            if len(clock_digits) <= 4:
                clock_digits = clock_digits.zfill(4)
                hour, minute = int(clock_digits[:2]), int(clock_digits[2:4])
                second = 0
            else:
                clock_digits = clock_digits[:6].ljust(6, "0")
                hour, minute, second = int(clock_digits[:2]), int(clock_digits[2:4]), int(clock_digits[4:6])
        try:
            return datetime.strptime(date_part, "%Y-%m-%d").replace(hour=hour, minute=minute, second=second)
        except ValueError:
            return None

    def _order_datetime(row: dict[str, Any]) -> str:
        date_value = row.get("order_date") or row.get("ord_dt") or row.get("execution_date")
        time_value = (row.get("execution_time") or row.get("cntr_tm") or
                      row.get("order_time") or row.get("ord_tmd"))
        parsed = _parse_trade_datetime(date_value, time_value)
        return parsed.strftime("%Y-%m-%d %H:%M:%S") if parsed else ""

    def _holding_period(buy_value: Any, sell_value: Any) -> str:
        """매수 체결부터 청산 체결까지 경과 시간을 'N일 HH:MM'으로 반환."""
        try:
            buy_dt = datetime.fromisoformat(str(buy_value).strip().replace("T", " "))
            sell_dt = datetime.fromisoformat(str(sell_value).strip().replace("T", " "))
            minutes = max(0, int((sell_dt - buy_dt).total_seconds() // 60))
            days, remainder = divmod(minutes, 1440)
            hours, mins = divmod(remainder, 60)
            return f"{days}일 {hours:02d}:{mins:02d}"
        except (TypeError, ValueError):
            return ""

    # 예약매도 전략은 원매수 체결 일시+종목+계좌로 연결합니다.
    strategy_by_lot: dict[tuple[str, str], str] = {}
    for reservation in reservations or []:
        strategy = str(reservation.get("strategy") or "").strip()
        buy_key = _datetime_key(reservation.get("buy_datetime"))
        stock_code = str(reservation.get("stock_code") or "").strip().zfill(6)
        if strategy and buy_key and stock_code:
            strategy_by_lot[(stock_code, buy_key)] = strategy
    chronological = sorted(orders, key=lambda x: (
        str(x.get("order_date") or ""),
        str(x.get("execution_time") or x.get("order_time") or ""),
        str(x.get("execution_no") or ""),
        str(x.get("order_no") or ""),
    ))

    expanded_orders: list[dict[str, Any]] = []
    for row in chronological:
        row["realized_profit"] = None
        row["realized_rate"] = None
        row["realized_quantity"] = 0
        row["buy_price"] = None
        row["holding_period"] = ""
        code = str(row.get("stock_code") or "").strip()
        qty = int(account._to_number(row.get("execution_quantity")))
        if not code or qty <= 0:
            continue
        amount = Decimal(str(row.get("execution_amount") or 0))
        if amount <= 0:
            amount = Decimal(str(row.get("execution_price") or 0)) * qty
        fee = account._floor_won(amount * fee_rate)
        side = str(row.get("side") or "").strip()
        # 저장된 과거 체결 데이터 중 side 코드가 숫자/문자 형태로 다르게
        # 들어온 경우에도 FIFO 매수·매도 방향을 동일하게 판별합니다.
        if side.isdigit():
            side = side.zfill(2)
        if side not in ("01", "02"):
            side_name = str(row.get("side_name") or row.get("sll_buy_dvsn_cd_name") or "").strip()
            if "매도" in side_name:
                side = "01"
            elif "매수" in side_name:
                side = "02"

        if account._is_short_open_order(row):
            # 대주매도 행도 매수단가 칸에는 해당 체결단가를 표시합니다.
            row["buy_price"] = float(Decimal(str(row.get("execution_price") or 0)))
            tax = account._floor_won(amount * account._transaction_tax_rate(row.get("order_date", "")))
            lot_datetime = _order_datetime(row)
            row["buy_datetime"] = lot_datetime
            row["strategy"] = strategy_by_lot.get((code, _datetime_key(lot_datetime)), "")
            short_lots.setdefault(code, []).append({
                "quantity": qty, "unit_proceeds": amount / qty,
                "unit_open_fee": Decimal(fee) / qty,
                "unit_open_tax": Decimal(tax) / qty,
                "buy_datetime": lot_datetime,
                "execution_no": str(row.get("execution_no") or "").strip(),
                "order_no": str(row.get("order_no") or "").strip(),
                "strategy": row["strategy"],
            })
            expanded_orders.append(row)
            continue

        if account._is_short_cover_order(row):
            remaining = qty
            lots = short_lots.setdefault(code, [])
            gross = Decimal("0"); basis = Decimal("0"); matched_total = 0
            matched_parts: list[dict[str, Any]] = []
            while remaining > 0 and lots:
                lot = lots[0]
                matched = min(remaining, int(lot["quantity"]))
                cover_amount = amount / qty * matched
                cover_fee = Decimal(account._floor_won(Decimal(fee) * matched / qty))
                open_fee = account._floor_won(lot["unit_open_fee"] * matched)
                open_tax = account._floor_won(lot["unit_open_tax"] * matched)
                proceeds = lot["unit_proceeds"] * matched
                gross += proceeds - cover_amount
                basis += proceeds
                # 대주매도 시 발생한 비용과 상환 시 비용을 상환 체결 건에 배분
                gross -= Decimal(open_fee + open_tax + int(cover_fee))
                matched_total += matched
                part_profit = proceeds - cover_amount - Decimal(open_fee + open_tax + int(cover_fee))
                matched_parts.append({
                    "buy_datetime": lot.get("buy_datetime") or "",
                    "strategy": lot.get("strategy") or "",
                    "holding_period": _holding_period(lot.get("buy_datetime"), _order_datetime(row)),
                    "quantity": matched,
                    "amount": cover_amount,
                    "basis": proceeds,
                    "profit": part_profit,
                })
                lot["quantity"] -= matched; remaining -= matched
                if lot["quantity"] <= 0: lots.pop(0)
            if matched_total:
                # 화면에는 FIFO로 대응된 매수 건 중 가장 최근 매수일시와
                # 그 매수 건에 대응하는 보유기간만 표시합니다.
                latest_part = max(
                    matched_parts,
                    key=lambda part: str(part.get("buy_datetime") or ""),
                )
                row["buy_datetime"] = latest_part.get("buy_datetime") or ""
                row["strategy"] = ", ".join(dict.fromkeys(
                    str(part["strategy"]) for part in matched_parts if part["strategy"]
                ))
                row["holding_period"] = latest_part.get("holding_period") or ""
                row["realized_profit"] = account._floor_won(gross)
                row["realized_rate"] = float(Decimal(row["realized_profit"]) / basis * 100) if basis else None
                row["realized_quantity"] = matched_total
                row["buy_price"] = float(basis / matched_total) if matched_total else None
                expanded_orders.append(row)
            else:
                expanded_orders.append(row)
            continue

        if side == "02":
            # 일반 매수 행의 매수단가는 자기 체결단가와 같습니다.
            row["buy_price"] = float(Decimal(str(row.get("execution_price") or 0)))
            lot_datetime = _order_datetime(row)
            row["buy_datetime"] = lot_datetime
            row["strategy"] = strategy_by_lot.get((code, _datetime_key(lot_datetime)), "")
            buy_lots.setdefault(code, []).append({
                "quantity": qty, "unit_cost": (amount + Decimal(fee)) / qty,
                "buy_datetime": lot_datetime,
                "execution_no": str(row.get("execution_no") or "").strip(),
                "order_no": str(row.get("order_no") or "").strip(),
                "strategy": row["strategy"],
            })
            expanded_orders.append(row)
            continue

        if side == "01":
            remaining = qty; lots = buy_lots.setdefault(code, [])
            gross = Decimal("0"); basis = Decimal("0"); matched_total = 0
            matched_parts: list[dict[str, Any]] = []
            sell_tax = account._floor_won(amount * account._transaction_tax_rate(row.get("order_date", "")))
            while remaining > 0 and lots:
                lot = lots[0]
                matched = min(remaining, int(lot["quantity"]))
                proceeds = amount / qty * matched
                cost = lot["unit_cost"] * matched
                allocated_fee = account._floor_won(Decimal(fee) * matched / qty)
                allocated_tax = account._floor_won(Decimal(sell_tax) * matched / qty)
                gross += proceeds - cost - allocated_fee - allocated_tax
                basis += cost
                matched_total += matched
                part_profit = proceeds - cost - allocated_fee - allocated_tax
                matched_parts.append({
                    "buy_datetime": lot.get("buy_datetime") or "",
                    "strategy": lot.get("strategy") or "",
                    "holding_period": _holding_period(lot.get("buy_datetime"), _order_datetime(row)),
                    "quantity": matched,
                    "amount": proceeds,
                    "basis": cost,
                    "profit": part_profit,
                })
                lot["quantity"] -= matched; remaining -= matched
                if lot["quantity"] <= 0: lots.pop(0)
            if matched_total:
                # 화면에는 FIFO로 대응된 매수 건 중 가장 최근 매수일시와
                # 그 매수 건에 대응하는 보유기간만 표시합니다.
                latest_part = max(
                    matched_parts,
                    key=lambda part: str(part.get("buy_datetime") or ""),
                )
                row["buy_datetime"] = latest_part.get("buy_datetime") or ""
                row["strategy"] = ", ".join(dict.fromkeys(
                    str(part["strategy"]) for part in matched_parts if part["strategy"]
                ))
                row["holding_period"] = latest_part.get("holding_period") or ""
                row["realized_profit"] = account._floor_won(gross)
                row["realized_rate"] = float(Decimal(row["realized_profit"]) / basis * 100) if basis else None
                row["realized_quantity"] = matched_total
                row["buy_price"] = float(basis / matched_total) if matched_total else None
                expanded_orders.append(row)
            else:
                expanded_orders.append(row)
        else:
            expanded_orders.append(row)

    orders[:] = expanded_orders
    return orders


def get_period_profit(
    account_id: str,
    start_date: str,
    end_date: str,
    orders: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """선택 기간 체결내역의 실현손익을 account.py 기존 계산기로 계산합니다."""
    selected_orders = orders if orders is not None else select_account_orders(
        account_id, start_date, end_date
    )
    return account.get_account_period_profit(
        account_id,
        start_date,
        end_date,
        selected_orders,
    )


def get_order_page_data(
    account_id: str,
    start_date: str | date | None = None,
    end_date: str | date | None = None,
    *,
    sync: bool = True,
) -> dict[str, Any]:
    """order.html에 전달할 계좌 체결내역·실현손익 데이터를 반환합니다.

    sync=True이면 먼저 API 최신 체결내역을 DB에 누적한 뒤,
    화면 데이터는 API 응답이 아니라 DB 누적 내역에서 읽습니다.
    """
    today = date.today()
    end_text = _date_text(end_date, today)
    start_text = _date_text(start_date, today - timedelta(days=365 * 5))

    if start_text > end_text:
        return {
            "success": False,
            "account_id": account_id,
            "orders": [],
            "profit": None,
            "sync": None,
            "error": "시작일은 종료일보다 늦을 수 없습니다.",
        }

    # 조회 시작일 이전 매수·대주매도 잔량도 FIFO 원가 복원에 필요하므로
    # 화면 조회기간보다 5년 앞선 시점부터 체결내역을 누적합니다.
    history_start = (datetime.strptime(start_text, "%Y-%m-%d").date() - timedelta(days=365 * 5)).strftime("%Y-%m-%d")
    sync_result = sync_account_orders(account_id, history_start, end_text) if sync else None
    if sync_result is not None and not sync_result.get("success"):
        return {
            "success": False,
            "account_id": account_id,
            "orders": [],
            "profit": None,
            "sync": sync_result,
            "error": sync_result.get("error"),
        }

    # 선행 체결을 포함해 FIFO 잔량을 구성한 뒤 조회 기간의 행만 화면에 표시합니다.
    history_orders = select_account_orders(account_id, history_start, end_text)
    reservations = db.select_tb_medo(active_only=False, account_id=account_id) or []
    add_order_realized_details(history_orders, reservations)
    def _iso_order_date(value: Any) -> str:
        raw = str(value or "").strip()
        if len(raw) == 8 and raw.isdigit():
            return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"
        return raw[:10]

    orders = [x for x in history_orders if start_text <= _iso_order_date(x.get("order_date")) <= end_text]
    profit = get_period_profit(account_id, start_text, end_text, history_orders)

    return {
        "success": True,
        "account_id": account_id,
        "start_date": start_text,
        "end_date": end_text,
        "orders": orders,
        "order_count": len(orders),
        "profit": profit,
        "sync": sync_result,
        "error": None,
    }
