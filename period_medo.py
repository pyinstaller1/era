"""기간 만료 자동청산 모듈. 체결 건별 예약, 계좌·종목별 DB 잠금으로 청산을 직렬화합니다."""
from __future__ import annotations

import json
import threading
import time
from datetime import date, datetime, time as clock_time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import account
import db
import medo

KST = ZoneInfo("Asia/Seoul")
SELL_TIME = clock_time(15, 18)
POLL_SECONDS = 10
LOOKBACK_DAYS = 365 * 5
_monitor_lock = threading.Lock()
_monitor_thread: threading.Thread | None = None
_item_locks: dict[int, threading.Lock] = {}


def _now() -> datetime:
    return datetime.now(KST)


def _int(value: Any) -> int:
    try:
        return int(float(str(value or "0").replace(",", "")))
    except (TypeError, ValueError):
        return 0


def calculate_sell_date(filled_at: datetime | str, hold_days: int) -> date:
    """체결일을 0일로 계산하고 XKRX 실제 거래일 기준으로 만기일을 계산합니다."""
    days = int(hold_days)
    if days < 0:
        raise ValueError("보유일수는 0 이상이어야 합니다.")
    if isinstance(filled_at, str):
        dt = datetime.fromisoformat(filled_at.strip().replace("Z", "+00:00"))
    else:
        dt = filled_at
    if dt.tzinfo is not None:
        dt = dt.astimezone(KST)
    start = dt.date()
    if days == 0:
        return start
    try:
        import exchange_calendars as xc
        calendar = xc.get_calendar("XKRX")
        sessions = calendar.sessions_in_range(
            (start + timedelta(days=1)).isoformat(),
            (start + timedelta(days=max(14, days * 3 + 10))).isoformat(),
        )
    except Exception as exc:
        raise RuntimeError(
            "한국거래소 거래일 달력을 불러오지 못했습니다. exchange_calendars 설치 및 XKRX 달력 범위를 확인하세요."
        ) from exc
    if len(sessions) < days:
        raise RuntimeError("한국거래소 거래일 달력에 만기 예정일이 없습니다.")
    return sessions[days - 1].date()


def register_execution(
    *, account_id: str, stock_code: str, stock_name: str, position_type: str,
    source_order_no: str, execution_key: str, filled_at: datetime | str,
    filled_qty: int, hold_days: int, loan_date: str | None = None,
) -> int | None:
    """실제 체결 건을 만기청산 대상으로 등록합니다. 주문 접수 건은 등록하지 않습니다."""
    if position_type not in ("normal", "loan"):
        raise ValueError("position_type은 normal 또는 loan이어야 합니다.")
    if int(filled_qty) <= 0:
        return None
    if isinstance(filled_at, str):
        dt = datetime.fromisoformat(filled_at.replace("Z", "+00:00"))
    else:
        dt = filled_at
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=KST)
    dt = dt.astimezone(KST)
    if position_type == "loan":
        loan_date = str(loan_date or "").replace("-", "")
        if len(loan_date) != 8 or not loan_date.isdigit():
            raise ValueError("대주매도 체결 건은 대출일자(YYYYMMDD)가 필요합니다.")
    sell_date = calculate_sell_date(dt, int(hold_days))
    return db.insert_tb_period_medo(
        account_id=account_id, stock_code=stock_code, stock_name=stock_name,
        position_type=position_type, source_order_no=source_order_no,
        execution_key=execution_key, filled_at=dt, hold_days=int(hold_days),
        sell_date=sell_date, filled_qty=int(filled_qty), loan_date=loan_date,
        sell_time=SELL_TIME.strftime("%H:%M:%S"), verbose=False,
    )


def _holding_for(row: dict[str, Any], holdings: list[dict[str, Any]]) -> dict[str, Any] | None:
    code = str(row.get("stock_code") or "").zfill(6)
    short = row.get("position_type") == "loan"
    expected_loan = str(row.get("loan_date") or "").replace("-", "")
    matches = []
    for holding in holdings:
        if str(holding.get("stock_code") or "").zfill(6) != code:
            continue
        is_short = str(holding.get("trade_type") or "").strip() == "유통대주"
        if short != is_short:
            continue
        if short:
            actual_loan = str(holding.get("loan_date") or "").replace("-", "")
            if expected_loan and actual_loan and expected_loan != actual_loan:
                continue
        matches.append(holding)
    if len(matches) > 1:
        raise RuntimeError(f"{code}: 같은 유형의 잔고가 여러 건이라 만기 청산 대상을 특정할 수 없습니다.")
    return matches[0] if matches else None


def _same_stock(order: dict[str, Any], row: dict[str, Any]) -> bool:
    return str(order.get("stock_code") or "").zfill(6) == str(row.get("stock_code") or "").zfill(6)


def _is_close_order(order: dict[str, Any], row: dict[str, Any]) -> bool:
    if not _same_stock(order, row):
        return False
    side = str(order.get("side") or "").strip()
    if row.get("position_type") == "loan":
        if not account._is_short_cover_order(order):
            return False
        expected = str(row.get("loan_date") or "").replace("-", "")
        actual = str(order.get("loan_date") or "").replace("-", "")
        return not expected or not actual or expected == actual
    return side == "01" and not account._is_short_open_order(order) and not account._is_short_cover_order(order)


def _fetch_state(account_id: str) -> tuple[list[dict], list[dict], list[dict]]:
    today = _now().date()
    result = account.get_account_orders(
        account_id, (today - timedelta(days=LOOKBACK_DAYS)).isoformat(), today.isoformat()
    )
    if not result or not result.get("success"):
        raise RuntimeError(f"{account_id}: 주문내역 조회 실패: {(result or {}).get('error')}")
    balance = account.get_account_balance(account_id)
    if not balance or not balance.get("success"):
        raise RuntimeError(f"{account_id}: 잔고 조회 실패: {(balance or {}).get('error')}")
    return result.get("unfilled") or [], result.get("filled") or [], balance.get("holdings") or []


def _linked_strategy_reservations(row: dict[str, Any]) -> list[dict[str, Any]]:
    """해당 체결 건과 같은 계좌·종목·매수 체결일시의 활성 전략 예약을 찾습니다."""
    rows = db.select_tb_medo(active_only=False, account_id=row.get("account_id")) or []
    code = str(row.get("stock_code") or "").zfill(6)
    filled = row.get("filled_at")
    if isinstance(filled, str):
        filled = datetime.fromisoformat(filled.replace("Z", "+00:00"))
    key = filled.astimezone(KST).strftime("%Y%m%d%H%M%S") if isinstance(filled, datetime) and filled.tzinfo else (
        filled.strftime("%Y%m%d%H%M%S") if isinstance(filled, datetime) else ""
    )
    matched = []
    for reservation in rows:
        if str(reservation.get("status") or "").upper() not in ("ACTIVE", "STOP_CANCEL_PENDING", "STOP_SELL_PENDING", "PERIOD_CANCEL"):
            continue
        if str(reservation.get("stock_code") or "").zfill(6) != code:
            continue
        short = row.get("position_type") == "loan"
        if (str(reservation.get("position_type") or "normal") == "short") != short:
            continue
        value = reservation.get("buy_datetime")
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                value = None
        if isinstance(value, datetime):
            reservation_key = value.astimezone(KST).strftime("%Y%m%d%H%M%S") if value.tzinfo else value.strftime("%Y%m%d%H%M%S")
            if key and reservation_key == key:
                matched.append(reservation)
    return matched


def _cancel_strategy_orders(row: dict[str, Any], unfilled: list[dict[str, Any]]) -> bool:
    """연결된 전략 익절 주문을 취소하고 미체결 해제가 확인될 때까지 청산을 보류합니다."""
    reservations = _linked_strategy_reservations(row)
    pending = False
    for reservation in reservations:
        rid = int(reservation["id"])
        lock = getattr(medo, "_reservation_locks", {}).setdefault(rid, threading.Lock())
        if not lock.acquire(blocking=False):
            return True
        try:
            order_no = str(reservation.get("sell_order_no") or "").strip()
            own = next((o for o in unfilled if order_no and str(o.get("order_no") or "").strip() == order_no), None)
            if own:
                pending = True
                # 같은 취소 요청을 반복하지 않도록 상태를 먼저 기록합니다.
                if str(reservation.get("status") or "") != "PERIOD_CANCEL":
                    result = account.revise_cancel_order(
                        str(row["account_id"]), own, action="cancel",
                        quantity=max(1, _int(own.get("unfilled_quantity"))),
                    )
                    if not result or not result.get("success"):
                        raise RuntimeError("기간 만료로 인한 전략 익절 주문 취소 결과를 확인할 수 없습니다.")
                    db.update_tb_medo(rid, status="PERIOD_CANCEL", completed_reason="기간 만료 청산으로 익절 주문 취소 요청")
            else:
                if str(reservation.get("status") or "") == "PERIOD_CANCEL":
                    db.update_tb_medo(
                        rid, status="CANCELLED", sell_order_no=None,
                        completed_at=_now(), completed_reason="기간 만료 청산으로 전략 익절 주문 취소",
                    )
        finally:
            lock.release()
    return pending


def _process_one(row: dict[str, Any]) -> dict[str, Any]:
    item_id = int(row["id"])
    account_id = str(row["account_id"])
    unfilled, filled, holdings = _fetch_state(account_id)

    # 주문 접수 여부가 불명확한 이전 기간 만료 주문은 주문번호가 확인될 때까지 재전송하지 않습니다.
    saved_numbers = row.get("sell_order_nos") or []
    if isinstance(saved_numbers, str):
        try:
            saved_numbers = json.loads(saved_numbers)
        except (TypeError, ValueError):
            saved_numbers = []
    saved_numbers = [str(x) for x in saved_numbers if str(x or "").strip()]
    if saved_numbers:
        already_filled = sum(
            _int(fill.get("execution_quantity"))
            for fill in filled
            if str(fill.get("order_no") or "").strip() in saved_numbers
            and _is_close_order(fill, row)
        )
        if already_filled > 0:
            new_remaining = max(0, _int(row.get("filled_qty")) - already_filled)
            db.update_tb_period_medo(item_id, remaining_qty=new_remaining, last_order_check_at=_now())
            row["remaining_qty"] = new_remaining
            if new_remaining <= 0:
                db.update_tb_period_medo(item_id, status="COMPLETED", completed_at=_now(), last_error=None)
                return {"id": item_id, "success": True, "reason": "기간 만료 청산 체결 완료"}
    # 저장된 주문번호만 이 예약 건의 주문으로 인정합니다. 같은 계좌·종목의
    # 다른 만기 예약 주문을 자기 주문으로 잘못 연결하면 중복 체결 차감이 발생합니다.
    own_open = [o for o in unfilled if _is_close_order(o, row)
                and str(o.get("order_no") or "").strip() in saved_numbers]
    if str(row.get("status") or "") == "VERIFY_PENDING":
        return {"id": item_id, "success": False, "reason": "이전 주문 접수 여부가 불명확하여 자동 재주문을 중단했습니다. 계좌 주문내역 확인이 필요합니다."}
    if saved_numbers and not own_open and str(row.get("status") or "") == "ORDER_PENDING":
        # 주문번호가 있으나 미체결/체결 내역 어디에도 나타나지 않으면 자동 재주문하지 않습니다.
        db.update_tb_period_medo(item_id, status="VERIFY_PENDING", last_order_check_at=_now(), last_error="기존 청산 주문의 최종 상태 확인 필요")
        return {"id": item_id, "success": False, "reason": "기존 청산 주문의 최종 상태 확인 필요"}
    if own_open:
        numbers = list(dict.fromkeys(saved_numbers + [str(o.get("order_no") or "") for o in own_open]))
        db.update_tb_period_medo(item_id, sell_order_nos=numbers, status="ORDER_PENDING", last_order_check_at=_now(), last_error="청산 주문 미체결 상태 확인 중")
        return {"id": item_id, "success": True, "reason": "기간 만료 청산 주문 미체결 감시 중"}

    holding = _holding_for(row, holdings)
    holding_qty = _int((holding or {}).get("holding_quantity"))
    sellable_qty = _int((holding or {}).get("sellable_quantity"))
    if holding_qty <= 0:
        db.update_tb_period_medo(item_id, remaining_qty=0, status="COMPLETED", completed_at=_now(), last_order_check_at=_now(), last_error=None)
        return {"id": item_id, "success": True, "reason": "실제 잔고 없음: 완료 처리"}

    # 기존 전략의 익절 주문이 있으면 취소 요청 후, 다음 조회에서 미체결 해제를 확인합니다.
    if _cancel_strategy_orders(row, unfilled):
        db.update_tb_period_medo(item_id, status="CANCEL_PENDING", last_order_check_at=_now(), last_error="전략 익절 주문 취소 및 미체결 해제 확인 대기")
        return {"id": item_id, "success": True, "reason": "전략 익절 주문 취소 확인 대기"}

    # 같은 계좌·종목의 다른 미체결 매도/상환 주문이 있으면 중복 청산하지 않습니다.
    blockers = [o for o in unfilled if _same_stock(o, row)]
    if blockers:
        db.update_tb_period_medo(item_id, status="WAITING", last_order_check_at=_now(), last_error="동일 계좌·종목의 다른 미체결 주문이 있어 청산 보류")
        return {"id": item_id, "success": True, "reason": "동일 종목의 다른 미체결 주문 확인 대기"}
    # 주문 접수 직후 DB 저장이 실패했을 가능성을 고려해, 만기 도래 후의
    # 동일 유형 청산 체결이 있는데 주문번호가 없으면 자동 재주문하지 않습니다.
    if not saved_numbers:
        due_text = str(row.get("sell_date") or "")[:10].replace("-", "")
        ambiguous_fills = [f for f in filled if _is_close_order(f, row)
                           and str(f.get("order_date") or "").replace("-", "")[:8] >= due_text]
        if ambiguous_fills:
            db.update_tb_period_medo(item_id, status="VERIFY_PENDING", last_order_check_at=_now(),
                                     last_error="만기일 이후 동일 종목 청산 체결 발견: 기존 주문 연결 확인 필요")
            return {"id": item_id, "success": False, "reason": "기존 청산 체결 여부 확인 필요"}

    qty = min(_int(row.get("remaining_qty")), holding_qty)
    if sellable_qty > 0:
        qty = min(qty, sellable_qty)
    if qty <= 0:
        raise RuntimeError("실제 청산 가능 수량이 없습니다.")

    if row.get("position_type") == "loan":
        loan_date = str(row.get("loan_date") or (holding or {}).get("loan_date") or "").replace("-", "")
        if len(loan_date) != 8 or not loan_date.isdigit():
            raise RuntimeError("대주 상환 대출일자를 확인할 수 없습니다.")
        placed = account.place_order(
            account_id=account_id, stock_code=str(row["stock_code"]), side="buy",
            quantity=qty, price_type="market", price=None,
            order_type="loan_repay", loan_date=loan_date,
        )
    else:
        placed = account.place_order(
            account_id=account_id, stock_code=str(row["stock_code"]), side="sell",
            quantity=qty, price_type="market", price=None, order_type="normal",
        )

    if not placed or not placed.get("success") or not placed.get("order_no"):
        # POST 응답이 불명확하면 주문 재전송 금지. 상태 확인 대기 상태로 남깁니다.
        db.update_tb_period_medo(item_id, status="VERIFY_PENDING", last_order_check_at=_now(), last_error="주문 접수 여부 확인 필요: " + str((placed or {}).get("message") or "응답 불명확"))
        return {"id": item_id, "success": False, "reason": "주문 접수 여부 확인 필요"}

    numbers = list(dict.fromkeys(saved_numbers + [str(placed["order_no"])]))
    if not db.update_tb_period_medo(
        item_id, sell_order_nos=numbers, status="ORDER_PENDING",
        last_order_check_at=_now(), last_error=None,
    ):
        raise RuntimeError("청산 주문은 접수됐지만 주문번호 DB 저장에 실패했습니다.")
    return {"id": item_id, "success": True, "reason": "기간 만료 청산 주문 접수", "order": placed, "quantity": qty}



def sync_tracked_source_orders() -> None:
    sources = db.select_tb_period_medo_source(status="TRACKING")
    if sources is None:
        raise RuntimeError("기간 만료 원주문 추적 DB 조회 실패")
    # 계좌별 주문내역은 한 번만 조회해 해당 원주문들에 배분합니다.
    by_account: dict[str, list[dict[str, Any]]] = {}
    for source in sources:
        by_account.setdefault(str(source.get("account_id") or ""), []).append(source)
    for account_id, account_sources in by_account.items():
        if not account_id:
            continue
        try:
            today = _now().date()
            result = account.get_account_orders(account_id, (today-timedelta(days=LOOKBACK_DAYS)).isoformat(), today.isoformat())
            if not result or not result.get("success"):
                raise RuntimeError((result or {}).get("error") or "체결내역 조회 실패")
            filled_rows = result.get("filled") or []
            unfilled_rows = result.get("unfilled") or []
            for source in account_sources:
                order_no = str(source.get("source_order_no") or "").strip()
                if not order_no:
                    continue
                try:
                    with db.period_medo_advisory_lock(account_id, source.get("stock_code") or "", order_no):
                        matches = [x for x in filled_rows if str(x.get("order_no") or "").strip() == order_no
                                   and str(x.get("stock_code") or "").zfill(6) == str(source.get("stock_code") or "").zfill(6)]
                        # inquire-daily-ccld output1의 tot_ccld_qty/tot_ccld_amt는 주문별 누적값.
                        # 여러 행이 반환되면 가장 큰 누적 수량만 적용합니다.
                        if matches:
                            fill = max(matches, key=lambda x: (_int(x.get("execution_quantity")), _int(x.get("execution_amount"))))
                            d = str(fill.get("order_date") or "").replace("-", "")[:8]
                            t = "".join(c for c in str(fill.get("execution_time") or fill.get("order_time") or "") if c.isdigit())
                            if len(d) != 8:
                                raise RuntimeError(f"{order_no}: 체결일자 확인 실패")
                            t = (t + "000000")[:6]
                            dt = datetime.strptime(d+t, "%Y%m%d%H%M%S").replace(tzinfo=KST)
                            loan = str(fill.get("loan_date") or source.get("loan_date") or "").replace("-", "") or None
                            sell_date = calculate_sell_date(dt, _int(source.get("hold_days")))
                            db.apply_period_source_cumulative_fill(
                                account_id=account_id, source_order_no=order_no,
                                cumulative_qty=_int(fill.get("execution_quantity")),
                                cumulative_amount=_int(fill.get("execution_amount")),
                                stock_code=source["stock_code"], stock_name=source.get("stock_name") or "",
                                position_type=source["position_type"], loan_date=loan, filled_at=dt,
                                hold_days=_int(source.get("hold_days")), sell_date=sell_date,
                                sell_time=SELL_TIME.strftime("%H:%M:%S"))
                        is_open = any(str(x.get("order_no") or "").strip() == order_no for x in unfilled_rows)
                        if not is_open:
                            db.update_tb_period_medo_source(account_id, order_no, "DONE")
                except Exception as exc:
                    print(f"기간 만료 체결 추적 오류 ({order_no}): {exc}")
        except Exception as exc:
            print(f"기간 만료 계좌 체결내역 조회 오류 ({account_id}): {exc}")


def run_period_medo() -> dict[str, Any]:
    """만기 도래 건을 점검합니다. 서버 시작 직후에도 호출할 수 있습니다."""
    sync_tracked_source_orders()
    rows = db.select_tb_period_medo(status=None, due_only=True)
    if rows is None:
        raise RuntimeError("기간 만료 매도 DB 조회 실패")
    results = []
    for row in rows:
        if str(row.get("status") or "WAITING") in ("COMPLETED", "CANCELLED"):
            continue
        item_id = int(row["id"])
        lock = _item_locks.setdefault(item_id, threading.Lock())
        if not lock.acquire(blocking=False):
            continue
        try:
            with db.period_medo_advisory_lock(str(row.get("account_id") or ""), str(row.get("stock_code") or "")):
                # 잠금 획득 후 최신 상태를 다시 읽어 다른 PC/worker가 먼저 처리한 결과를 반영합니다.
                latest_rows = db.select_tb_period_medo(status=None, account_id=str(row.get("account_id") or ""), due_only=True)
                if latest_rows is None:
                    raise RuntimeError("기간 만료 예약 재조회 실패")
                latest = next((x for x in latest_rows if int(x.get("id") or 0) == item_id), None)
                if latest is not None and str(latest.get("status") or "") not in ("COMPLETED", "CANCELLED"):
                    results.append(_process_one(latest))
        except Exception as exc:
            db.update_tb_period_medo(item_id, last_order_check_at=_now(), last_error=str(exc))
            results.append({"id": item_id, "success": False, "reason": str(exc)})
        finally:
            lock.release()
    return {"success": all(x.get("success", True) for x in results), "count": len(results), "results": results}


def _monitor_loop() -> None:
    while True:
        try:
            run_period_medo()
        except Exception as exc:
            print(f"기간 만료 매도 모니터링 오류: {exc}")
        time.sleep(POLL_SECONDS)


def ensure_monitoring_started() -> bool:
    """서버 프로세스에서 기간 만료 매도 점검 스레드를 한 번만 시작합니다."""
    global _monitor_thread
    with _monitor_lock:
        if _monitor_thread and _monitor_thread.is_alive():
            return False
        # 시작 직후 만기 경과 건을 즉시 점검한 뒤 백그라운드 감시를 시작합니다.
        _monitor_thread = threading.Thread(target=_monitor_loop, name="period-medo-monitor", daemon=True)
        _monitor_thread.start()
        return True
