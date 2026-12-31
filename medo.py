"""일반 매수 보유분 매도 및 대주 보유분 상환 예약 모니터링."""
from __future__ import annotations

from datetime import date, datetime, time as clock_time, timedelta
from zoneinfo import ZoneInfo
import threading
import hashlib
import json
import time
from typing import Any

import account
import db

POLL_SECONDS = 10
RETRY_SECONDS = 600
STOP_MONITOR_START_TIME = clock_time(8, 30)
KST = ZoneInfo("Asia/Seoul")
UNFILLED_LOOKBACK_DAYS = 365 * 5
_monitor_lock = threading.Lock()
_monitor_thread: threading.Thread | None = None
_reservation_locks: dict[int, threading.Lock] = {}
_next_retry_at: dict[int, float] = {}
_quote_lock = threading.RLock()
_quote_sockets: dict[str, Any] = {}
_quote_threads: dict[str, threading.Thread] = {}
_quote_cache: dict[tuple[str, str], dict[str, Any]] = {}
_quote_errors: dict[str, str] = {}


def _quote_reader(account_id: str, ws: Any) -> None:
    """account.py의 웹소켓 연결에서 실시간 호가를 받아 캐시에 보관합니다."""
    while True:
        with _quote_lock:
            if _quote_sockets.get(account_id) is not ws:
                return
        try:
            message = ws.receive(timeout=1.0)
            if message and message.get("type") == "hoga":
                code = str(message.get("stock_code") or "").zfill(6)
                with _quote_lock:
                    _quote_cache[(account_id, code)] = {**message, "received_at": time.monotonic()}
                    _quote_errors.pop(account_id, None)
        except Exception as exc:
            with _quote_lock:
                _quote_errors[account_id] = str(exc)
                if _quote_sockets.get(account_id) is ws:
                    _quote_sockets.pop(account_id, None)
            try:
                ws.close()
            except Exception:
                pass
            return


def _ensure_quote_subscription(account_id: str, stock_code: str) -> None:
    """계좌별 account.KisAccountWebSocket을 재사용해 종목 호가를 구독합니다."""
    code = str(stock_code).strip().zfill(6)
    with _quote_lock:
        ws = _quote_sockets.get(account_id)
        if ws is None:
            ws = account.get_shared_kis_websocket(account_id, "medo")
            _quote_sockets[account_id] = ws
            thread = threading.Thread(target=_quote_reader, args=(account_id, ws), name=f"medo-quote-{account_id}", daemon=True)
            _quote_threads[account_id] = thread
            thread.start()
        ws.subscribe(code)


def _get_realtime_quote(account_id: str, stock_code: str) -> dict[str, Any] | None:
    with _quote_lock:
        quote = _quote_cache.get((account_id, str(stock_code).strip().zfill(6)))
        if not quote or time.monotonic() - quote.get("received_at", 0) > 15:
            return None
        return dict(quote)


def _stop_condition(reservation: dict, quote: dict[str, Any] | None) -> tuple[bool, str]:
    stop_price = _f(reservation.get("stop_loss_price"))
    if stop_price <= 0:
        return False, "손절 비활성화"
    if not quote:
        return False, "실시간 호가 수신 대기"
    if _is_short(reservation):
        best_price = _i((quote.get("ask") or {}).get("1", {}).get("price"))
    else:
        best_price = _i((quote.get("bid") or {}).get("1", {}).get("price"))
    total_ask = _i(quote.get("total_ask_quantity"))
    if best_price <= 0:
        return False, "1호가 가격 확인 대기"
    hit = best_price >= stop_price if _is_short(reservation) else best_price <= stop_price
    thin_ask = total_ask <= 10
    return hit or thin_ask, "손절가 도달" if hit else "매도 잔량 10주 이하" if thin_ask else "손절 조건 미충족"


def _i(value: Any) -> int:
    try:
        return int(float(value or 0))
    except (TypeError, ValueError):
        return 0


def _f(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _now_kst() -> datetime:
    return datetime.now(KST)


def _retry_ready(reservation: dict) -> bool:
    value = reservation.get("next_retry_at")
    if not value:
        return True
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return True
    if value.tzinfo is None:
        value = value.replace(tzinfo=KST)
    return _now_kst() >= value.astimezone(KST)


def _schedule_retry(reserve_id: int) -> None:
    db.update_tb_medo(
        reserve_id,
        next_retry_at=_now_kst() + timedelta(seconds=RETRY_SECONDS),
    )


def _clear_retry(reserve_id: int) -> None:
    db.update_tb_medo(reserve_id, next_retry_at=None)


def _is_weekday(now: datetime | None = None) -> bool:
    return (now or _now_kst()).weekday() < 5


def _same_code(row: dict, code: str) -> bool:
    return str(row.get("stock_code") or "").strip().zfill(6) == str(code).strip().zfill(6)


def _is_short(reservation: dict) -> bool:
    return str(reservation.get("position_type") or "normal").lower() == "short"


def _find_holding(holdings: list[dict], reservation: dict) -> dict | None:
    code = str(reservation.get("stock_code") or "").strip().zfill(6)
    short = _is_short(reservation)
    loan_date = str(reservation.get("loan_date") or "").replace("-", "").strip()
    matches = []
    for holding in holdings:
        if not _same_code(holding, code):
            continue
        is_short_holding = str(holding.get("trade_type") or "").strip() == "유통대주"
        if short != is_short_holding:
            continue
        if short and loan_date:
            h_loan = str(holding.get("loan_date") or "").replace("-", "").strip()
            if h_loan != loan_date:
                continue
        matches.append(holding)
    if len(matches) > 1:
        raise RuntimeError(f"{code}: 같은 유형의 잔고가 여러 건이라 구분할 수 없습니다.")
    return matches[0] if matches else None


def _is_relevant_order(order: dict, reservation: dict) -> bool:
    if not _same_code(order, str(reservation.get("stock_code") or "")):
        return False
    if _is_short(reservation):
        if not account._is_short_cover_order(order):
            return False
        expected = str(reservation.get("loan_date") or "").replace("-", "")
        actual = str(order.get("loan_date") or "").replace("-", "")
        return not expected or not actual or expected == actual
    if account._is_short_cover_order(order) or account._is_short_open_order(order):
        return False
    return str(order.get("side") or "").strip() == "01" or "매도" in str(order.get("side_name") or "")


def _orders_for_reservation(orders: list[dict], reservation: dict) -> list[dict]:
    return [o for o in orders if _is_relevant_order(o, reservation)]


def _order_by_number(orders: list[dict], order_no: str) -> dict | None:
    if not order_no:
        return None
    return next((o for o in orders if str(o.get("order_no") or "").strip() == order_no), None)


def _order_filled(filled: list[dict], order_no: str, reservation: dict) -> int:
    if not order_no:
        return 0
    return sum(
        _i(o.get("execution_quantity"))
        for o in filled
        if str(o.get("order_no") or "").strip() == order_no and _is_relevant_order(o, reservation)
    )


def _datetime_key(value: Any) -> str:
    return "".join(ch for ch in str(value or "") if ch.isdigit())[:14]


def _normal_lot_remaining_qty(reservation: dict, filled: list[dict]) -> int | None:
    """선택한 매수 체결 건의 잔량을 계산합니다. 예약 매도 체결은 해당 매수 건에 귀속하고, 수동 매도는 FIFO로 차감합니다."""
    if _is_short(reservation):
        return None
    buy_key = _datetime_key(reservation.get("buy_datetime"))
    if not buy_key:
        return None
    account_id = str(reservation.get("account_id") or "")
    code = str(reservation.get("stock_code") or "").zfill(6)
    reservations = db.select_tb_medo(active_only=False, account_id=account_id) or []
    linked_orders: dict[str, str] = {}
    for item in reservations:
        if (str(item.get("stock_code") or "").zfill(6) != code
                or str(item.get("position_type") or "normal") != "normal"
                or item.get("buy_datetime") is None):
            continue
        lot_key = _datetime_key(item.get("buy_datetime"))
        order_numbers = item.get("sell_order_nos") or []
        if isinstance(order_numbers, str):
            try:
                import json
                order_numbers = json.loads(order_numbers)
            except Exception:
                order_numbers = []
        for order_number in order_numbers:
            if str(order_number or "").strip():
                linked_orders[str(order_number).strip()] = lot_key
        current_order = str(item.get("sell_order_no") or "").strip()
        if current_order:
            linked_orders[current_order] = lot_key
    trades = [
        o for o in (filled or [])
        if _same_code(o, code)
        and not account._is_short_open_order(o)
        and not account._is_short_cover_order(o)
        and str(o.get("side") or "").strip() in ("01", "02")
        and _i(o.get("execution_quantity")) > 0
    ]
    trades.sort(key=lambda o: (
        str(o.get("order_date") or "").replace("-", ""),
        str(o.get("execution_time") or o.get("order_time") or "").replace(":", "").zfill(6),
        str(o.get("order_no") or ""),
    ))
    lots: list[dict[str, Any]] = []
    for trade in trades:
        qty = _i(trade.get("execution_quantity"))
        if str(trade.get("side") or "").strip() == "02":
            key = _datetime_key(
                str(trade.get("order_date") or "")
                + str(trade.get("execution_time") or trade.get("order_time") or "")
            )
            lots.append({"key": key, "qty": qty})
            continue
        order_no = str(trade.get("order_no") or "").strip()
        linked_key = linked_orders.get(order_no)
        targets = [lot for lot in lots if lot["key"] == linked_key] if linked_key else lots
        for lot in targets:
            if qty <= 0:
                break
            used = min(qty, lot["qty"])
            lot["qty"] -= used
            qty -= used
    target = next((lot for lot in lots if lot["key"] == buy_key), None)
    return int(target["qty"]) if target else 0


def _place_limit(reservation: dict, quantity: int) -> dict:
    account_id = str(reservation["account_id"])
    code = str(reservation["stock_code"]).zfill(6)
    price = int(_f(reservation.get("take_profit_price")))
    if price <= 0 or quantity <= 0:
        raise ValueError("익절가 또는 주문 수량이 올바르지 않습니다.")
    if _is_short(reservation):
        loan_date = str(reservation.get("loan_date") or "").replace("-", "")
        if not loan_date:
            raise ValueError("대주 상환 대출일자를 확인할 수 없습니다.")
        return account.place_order(
            account_id=account_id, stock_code=code, side="buy", quantity=quantity,
            price_type="limit", price=price, order_type="loan_repay", loan_date=loan_date,
        )
    return account.place_order(
        account_id=account_id, stock_code=code, side="sell", quantity=quantity,
        price_type="limit", price=price, order_type="normal",
    )


def _hoga_tick(price: int) -> int:
    """국내주식 가격대별 호가단위를 반환합니다."""
    if price < 2_000: return 1
    if price < 5_000: return 5
    if price < 20_000: return 10
    if price < 50_000: return 50
    if price < 200_000: return 100
    if price < 500_000: return 500
    return 1_000


def _valid_hoga_price(raw_price: float, is_short: bool) -> int:
    price = max(1, int(raw_price))
    for _ in range(20):
        tick = _hoga_tick(price)
        adjusted = ((price + tick - 1) // tick) * tick if is_short else (price // tick) * tick
        if adjusted == price: return price
        price = max(1, adjusted)
    return price


def _stop_limit_price(reservation: dict, loss_pct: int) -> int:
    stop_price = _f(reservation.get("stop_loss_price"))
    if stop_price <= 0: raise ValueError("등록된 손절가가 올바르지 않습니다.")
    is_short = _is_short(reservation)
    raw_price = stop_price * (1 + loss_pct / 100) if is_short else stop_price * (1 - loss_pct / 100)
    return _valid_hoga_price(raw_price, is_short)


def _place_stop_limit(reservation: dict, quantity: int, loss_pct: int = 10) -> dict:
    account_id = str(reservation["account_id"])
    code = str(reservation["stock_code"]).zfill(6)
    price = _stop_limit_price(reservation, loss_pct)
    if quantity <= 0: raise ValueError("손절 주문 수량이 올바르지 않습니다.")
    if _is_short(reservation):
        loan_date = str(reservation.get("loan_date") or "").replace("-", "")
        if not loan_date: raise ValueError("대주 상환 대출일자를 확인할 수 없습니다.")
        return account.place_order(account_id=account_id, stock_code=code, side="buy", quantity=quantity,
                                   price_type="limit", price=price, order_type="loan_repay", loan_date=loan_date)
    return account.place_order(account_id=account_id, stock_code=code, side="sell", quantity=quantity,
                               price_type="limit", price=price, order_type="normal")


def _get_unfilled_orders(account_id: str) -> list[dict]:
    today = date.today()
    start = (today - timedelta(days=UNFILLED_LOOKBACK_DAYS)).isoformat()
    result = account.get_account_orders(account_id, start, today.isoformat())
    if not result or not result.get("success"):
        raise RuntimeError(f"{account_id}: 손절 주문 조회 실패: {(result or {}).get('error')}")
    return result.get("unfilled") or []


def _fetch_account_state(account_id: str) -> tuple[list[dict], list[dict], list[dict]]:
    today = date.today()
    start = (today - timedelta(days=UNFILLED_LOOKBACK_DAYS)).isoformat()
    result = account.get_account_orders(account_id, start, today.isoformat())
    if not result or not result.get("success"):
        raise RuntimeError(f"{account_id}: 주문내역 조회 실패: {(result or {}).get('error')}")
    balance = account.get_account_balance(account_id)
    if not balance or not balance.get("success"):
        raise RuntimeError(f"{account_id}: 잔고 조회 실패: {(balance or {}).get('error')}")
    return result.get("unfilled") or [], result.get("filled") or [], balance.get("holdings") or []



def _sync_reservation_fills(reservation: dict, filled: list[dict]) -> dict:
    """계좌 체결내역에서 해당 예약 주문의 체결을 중복 없이 적재하고 누적 집계합니다."""
    reserve_id = int(reservation["id"])
    order_numbers = reservation.get("sell_order_nos") or []
    if isinstance(order_numbers, str):
        try:
            order_numbers = json.loads(order_numbers)
        except Exception:
            order_numbers = []
    current_no = str(reservation.get("sell_order_no") or "").strip()
    linked = {str(x).strip() for x in order_numbers if str(x or "").strip()}
    if current_no:
        linked.add(current_no)
    for row in filled or []:
        order_no = str(row.get("order_no") or "").strip()
        if not order_no or order_no not in linked or not _is_relevant_order(row, reservation):
            continue
        qty = _i(row.get("execution_quantity"))
        price = _f(row.get("execution_price"))
        if qty <= 0 or price <= 0:
            continue
        exec_date = str(row.get("order_date") or row.get("execution_date") or "").replace("-", "")[:8]
        exec_time = str(row.get("execution_time") or row.get("order_time") or "")
        # 증권사 체결번호가 있으면 우선 사용하고, 없으면 체결 속성 전체로 안정적인 키를 만듭니다.
        broker_exec_id = next((row.get(k) for k in ("execution_no", "exec_no", "execution_id", "exec_id") if row.get(k) not in (None, "")), None)
        identity = f"{order_no}|{broker_exec_id}" if broker_exec_id else f"{order_no}|{exec_date}|{exec_time}|{qty}|{price}|{json.dumps(row, ensure_ascii=False, sort_keys=True, default=str)}"
        key = hashlib.sha256(identity.encode("utf-8")).hexdigest()
        db.insert_tb_medo_fill(
            reserve_id, key, order_no, exec_date, exec_time, qty, price, row
        )
    return db.select_tb_medo_fill_summary(reserve_id)


def _process_one(reservation: dict) -> dict:
    rid = int(reservation["id"])
    account_id = str(reservation.get("account_id") or "").strip()
    order_no = str(reservation.get("sell_order_no") or "").strip()
    unfilled, filled, holdings = _fetch_account_state(account_id)
    holding = _find_holding(holdings, reservation)
    current = _f((holding or {}).get("current_price"))
    holding_qty = _i((holding or {}).get("holding_quantity"))
    sellable_qty = _i((holding or {}).get("sellable_quantity"))
    lot_remaining = _normal_lot_remaining_qty(reservation, filled)
    if lot_remaining is not None:
        holding_qty = min(holding_qty, lot_remaining)
        sellable_qty = min(sellable_qty, lot_remaining) if sellable_qty > 0 else lot_remaining
    remaining = _i(reservation.get("remaining_qty"))
    tp = _f(reservation.get("take_profit_price"))
    sl = _f(reservation.get("stop_loss_price"))
    own_open = _order_by_number(unfilled, order_no)
    fill_summary = _sync_reservation_fills(reservation, filled)
    filled_qty = _i(fill_summary.get("filled_qty"))
    remaining = max(0, _i(reservation.get("reserve_qty")) - filled_qty)
    db.update_tb_medo(rid, remaining_qty=remaining)

    # 부분 체결은 미체결 주문이 살아 있는 동안에도 즉시 누적 반영합니다.
    if remaining <= 0:
        _clear_retry(rid)
        db.update_tb_medo(
            rid, remaining_qty=0, sell_order_no=None, status="COMPLETED",
            completed_at=_now_kst(), completed_reason="예약 수량 전량 체결",
        )
        return {"reserve_id": rid, "success": True, "reason": "예약 수량 전량 체결", "current_price": current, "holding_quantity": holding_qty}

    status = str(reservation.get("status") or "ACTIVE")
    if order_no and own_open is None:
        db.update_tb_medo(rid, sell_order_no=None)
        order_no = ""

    if status == "CANCEL_PENDING":
        if own_open:
            if not _retry_ready(reservation):
                return {"reserve_id": rid, "success": True, "reason": "사용자 취소 재시도 대기"}
            result = account.revise_cancel_order(
                account_id, own_open, action="cancel",
                quantity=max(1, _i(own_open.get("unfilled_quantity"))),
            )
            if not result or not result.get("success"):
                _schedule_retry(rid)
                raise RuntimeError("예약 익절 주문 취소 결과를 확인할 수 없습니다.")
            _schedule_retry(rid)
            return {"reserve_id": rid, "success": True, "reason": "사용자 취소 요청 재전송"}
        _clear_retry(rid)
        db.update_tb_medo(rid, status="CANCELLED", sell_order_no=None, completed_at=_now_kst(), completed_reason="사용자 취소")
        return {"reserve_id": rid, "success": True, "reason": "예약 취소 완료"}

    if holding is None or holding_qty <= 0:
        _clear_retry(rid)
        db.update_tb_medo(
            rid, status="COMPLETED", sell_order_no=None, completed_at=_now_kst(),
            completed_reason="실제 보유 잔고 없음", remaining_qty=0,
        )
        return {"reserve_id": rid, "success": True, "reason": "실제 잔고 없음: 예약 완료 처리", "current_price": current, "holding_quantity": holding_qty}
    now = _now_kst()
    stop_enabled = sl > 0
    stop_hit = False
    stop_reason = "손절 감시 시작 전" if stop_enabled else "손절 비활성화"
    if stop_enabled and now.weekday() < 5 and now.time() >= STOP_MONITOR_START_TIME:
        _ensure_quote_subscription(account_id, str(reservation.get("stock_code") or ""))
        quote = _get_realtime_quote(account_id, str(reservation.get("stock_code") or ""))
        stop_hit, stop_reason = _stop_condition(reservation, quote)
    if stop_enabled and (stop_hit or status in ("STOP_CANCEL_PENDING", "STOP_SELL_PENDING")):
        # 손절 전 기존 익절 주문을 취소하고, 다음 점검에서 미체결 해제를 확인한 뒤 시장가 주문합니다.
        if own_open:
            if status == "STOP_SELL_PENDING":
                return {"reserve_id": rid, "success": True, "reason": "손절 시장가 주문 미체결 감시 중", "current_price": current}
            if not _retry_ready(reservation):
                return {"reserve_id": rid, "success": True, "reason": "익절 주문 취소 재시도 대기", "current_price": current}
            cancel_result = account.revise_cancel_order(
                account_id, own_open, action="cancel",
                quantity=max(1, _i(own_open.get("unfilled_quantity"))),
            )
            if not cancel_result or not cancel_result.get("success"):
                _schedule_retry(rid)
                raise RuntimeError("익절 주문 취소 결과를 확인할 수 없습니다.")
            _schedule_retry(rid)
            db.update_tb_medo(rid, status="STOP_CANCEL_PENDING")
            return {"reserve_id": rid, "success": True, "reason": f"{stop_reason}: 익절 주문 취소 요청", "current_price": current}
        qty = min(remaining, holding_qty, sellable_qty if sellable_qty > 0 else holding_qty)
        if qty <= 0:
            return {"reserve_id": rid, "success": False, "reason": "손절 주문 가능 수량 없음"}
        if not _retry_ready(reservation):
            return {"reserve_id": rid, "success": True, "reason": "손절 시장가 주문 재시도 대기", "current_price": current}
        placed = _place_stop_limit(reservation, qty, 10)
        if not placed or not placed.get("success") or not placed.get("order_no"):
            _schedule_retry(rid)
            raise RuntimeError("1차 손절 지정가 주문 접수 결과를 확인할 수 없습니다.")
        stop_order_no = str(placed["order_no"])
        db.update_tb_medo(rid, sell_order_no=stop_order_no, status="STOP_SELL_PENDING")
        # 최초 -10% 주문 후 1초 간격으로 미체결 잔량을 -20%, -30%로 정정합니다.
        for loss_pct in (20, 30):
            time.sleep(1)
            latest_unfilled = _get_unfilled_orders(account_id)
            latest_order = _order_by_number(latest_unfilled, stop_order_no)
            if not latest_order: break
            unfilled_qty = _i(latest_order.get("unfilled_quantity"))
            if unfilled_qty <= 0: break
            revise_price = _stop_limit_price(reservation, loss_pct)
            revised = account.revise_cancel_order(account_id, latest_order, action="modify",
                                                  quantity=unfilled_qty, price=revise_price)
            if not revised or not revised.get("success"):
                raise RuntimeError(f"{loss_pct}% 손절가 정정 주문 접수 결과를 확인할 수 없습니다.")
            new_order_no = str(revised.get("order_no") or "").strip()
            if new_order_no:
                stop_order_no = new_order_no
                db.update_tb_medo(rid, sell_order_no=stop_order_no, status="STOP_SELL_PENDING")
        _schedule_retry(rid)
        return {"reserve_id": rid, "success": True, "reason": "손절 지정가 주문 및 단계별 가격 정정 완료",
                "order": placed, "current_price": current, "quantity": qty}

    if own_open:
        return {"reserve_id": rid, "success": True, "reason": "익절 지정가 주문 미체결 감시 중", "current_price": current, "holding_quantity": holding_qty, "pending_quantity": _i(own_open.get("unfilled_quantity"))}

    # 주문이 만료·취소되었거나 아직 접수되지 않은 경우, 남은 수량으로 익절 지정가를 다시 접수합니다.
    if str(reservation.get("status") or "") == "STOP_SELL_PENDING":
        return {"reserve_id": rid, "success": True, "reason": "손절 주문 체결 확인 대기", "current_price": current}
    qty = min(remaining, holding_qty, sellable_qty if sellable_qty > 0 else holding_qty)
    if qty <= 0:
        return {"reserve_id": rid, "success": False, "reason": "익절 주문 가능 수량 없음"}
    if not _retry_ready(reservation):
        return {"reserve_id": rid, "success": True, "reason": "익절 주문 재접수 대기"}
    try:
        placed = _place_limit(reservation, qty)
    except Exception:
        _schedule_retry(rid)
        raise
    if not placed or not placed.get("success") or not placed.get("order_no"):
        _schedule_retry(rid)
        raise RuntimeError("익절 지정가 주문번호를 확인할 수 없습니다.")
    _clear_retry(rid)
    db.update_tb_medo(rid, sell_order_no=str(placed["order_no"]), status="ACTIVE")
    return {"reserve_id": rid, "success": True, "reason": "익절 지정가 주문 접수", "order": placed, "current_price": current, "quantity": qty}


def run_medo(execute: bool = False) -> dict[str, Any]:
    """예약을 점검합니다. execute=True는 예약 주문 및 손절 주문을 실제 전송합니다."""
    reservations = db.select_tb_medo(active_only=True)
    if reservations is None:
        raise RuntimeError("예약 매도 DB 조회 실패")
    results = []
    for reservation in reservations:
        if not execute:
            try:
                unfilled, _, holdings = _fetch_account_state(str(reservation.get("account_id") or ""))
                holding = _find_holding(holdings, reservation)
                results.append({
                    "reserve_id": reservation.get("id"), "account_id": reservation.get("account_id"),
                    "stock_code": reservation.get("stock_code"), "stock_name": reservation.get("stock_name"),
                    "position_type": reservation.get("position_type"),
                    "current_price": _f((holding or {}).get("current_price")),
                    "holding_quantity": _i((holding or {}).get("holding_quantity")),
                    "pending_quantity": sum(_i(o.get("unfilled_quantity")) for o in _orders_for_reservation(unfilled, reservation)),
                    "reason": "서버 모니터링 대상" if holding else "실제 잔고 없음",
                })
            except Exception as exc:
                results.append({"reserve_id": reservation.get("id"), "success": False, "reason": str(exc)})
            continue
        lock = _reservation_locks.setdefault(int(reservation["id"]), threading.Lock())
        if not lock.acquire(blocking=False):
            continue
        try:
            results.append(_process_one(reservation))
        except Exception as exc:
            # 오류가 나도 진행 중 상태(CANCEL_PENDING/STOP_CANCEL_PENDING 등)를
            # ERROR로 덮어쓰지 않아 다음 10분 재시도에서 같은 단계가 이어지게 합니다.
            db.update_tb_medo(reservation["id"], completed_reason=f"오류: {exc}")
            results.append({"reserve_id": reservation.get("id"), "success": False, "reason": str(exc)})
        finally:
            lock.release()
    return {"success": all(x.get("success", True) for x in results), "execute": execute, "count": len(results), "results": results}


def start_reservation(reserve_id: int) -> dict[str, Any]:
    """등록 직후 주문번호가 없으면 시간과 관계없이 익절 주문을 시도합니다."""
    reservation = db.select_tb_medo_one(reserve_id)
    if not reservation:
        raise RuntimeError("등록한 예약을 DB에서 찾을 수 없습니다.")

    lock = _reservation_locks.setdefault(int(reserve_id), threading.Lock())
    with lock:
        if str(reservation.get("sell_order_no") or "").strip():
            ensure_monitoring_started()
            return {
                "success": True, "queued": True,
                "order_no": reservation.get("sell_order_no"),
                "message": "이미 주문번호가 등록되어 있어 기존 주문을 감시합니다.",
            }

        try:
            unfilled, filled, holdings = _fetch_account_state(str(reservation["account_id"]))
            holding = _find_holding(holdings, reservation)
            if not holding:
                raise RuntimeError("선택한 유형의 실제 잔고를 찾을 수 없습니다.")

            holding_qty = _i(holding.get("holding_quantity"))
            sellable = _i(holding.get("sellable_quantity"))
            lot_remaining = _normal_lot_remaining_qty(reservation, filled)
            if lot_remaining is not None:
                holding_qty = min(holding_qty, lot_remaining)
                sellable = min(sellable, lot_remaining) if sellable > 0 else lot_remaining
            qty = min(_i(reservation.get("remaining_qty")), holding_qty)
            if sellable > 0:
                qty = min(qty, sellable)
            if qty <= 0:
                raise RuntimeError("실제 주문 가능 잔고가 없습니다.")

            # DB 주문번호가 비어 있어도 계좌 미체결에서 기존 주문을 찾으면 번호만 연결합니다.
            matching = _orders_for_reservation(unfilled, reservation)
            if matching:
                found_no = str(matching[0].get("order_no") or "").strip()
                if found_no:
                    db.update_tb_medo(
                        reserve_id, sell_order_no=found_no, status="ACTIVE",
                        next_retry_at=None,
                    )
                    ensure_monitoring_started()
                    return {
                        "success": True, "queued": True, "order_no": found_no,
                        "message": "계좌 미체결 내역에서 기존 주문을 확인해 주문번호를 저장했습니다.",
                    }

            placed = _place_limit(reservation, qty)
            if not placed or not placed.get("success") or not placed.get("order_no"):
                raise RuntimeError("익절 지정가 주문번호를 확인할 수 없습니다.")

            if not db.update_tb_medo(
                reserve_id, sell_order_no=str(placed["order_no"]), status="ACTIVE",
                next_retry_at=None,
            ):
                raise RuntimeError("주문은 접수됐지만 주문번호 DB 저장에 실패했습니다.")
            result = dict(placed)
        except Exception as exc:
            _schedule_retry(reserve_id)
            ensure_monitoring_started()
            return {
                "success": True, "queued": True, "order_no": None,
                "message": f"예약은 유지하고 10분 후 다시 주문을 시도합니다: {exc}",
            }

    ensure_monitoring_started()
    return result


def cancel_reservation(reserve_id: int) -> dict[str, Any]:
    reservation = db.select_tb_medo_one(reserve_id)
    if not reservation:
        raise RuntimeError("예약을 찾을 수 없습니다.")
    account_id = str(reservation["account_id"])
    order_no = str(reservation.get("sell_order_no") or "")
    if order_no:
        unfilled, _, _ = _fetch_account_state(account_id)
        own_open = _order_by_number(unfilled, order_no)
        if own_open:
            result = account.revise_cancel_order(account_id, own_open, "cancel", max(1, _i(own_open.get("unfilled_quantity"))))
            if not result or not result.get("success"):
                raise RuntimeError("익절 주문 취소 결과를 확인할 수 없습니다.")
            db.update_tb_medo(
                reserve_id, status="CANCEL_PENDING",
                next_retry_at=_now_kst() + timedelta(seconds=RETRY_SECONDS),
            )
            return {"success": True, "message": "익절 주문 취소 요청. 미체결 해제를 확인 중입니다."}
    db.update_tb_medo(
        reserve_id, status="CANCELLED", next_retry_at=None,
        completed_at=_now_kst(), completed_reason="사용자 취소",
    )
    return {"success": True, "message": "예약 취소 완료"}


def _monitor_loop() -> None:
    while True:
        try:
            run_medo(execute=True)
        except Exception as exc:
            print(f"예약 매도 모니터링 오류: {exc}")
        time.sleep(POLL_SECONDS)


def ensure_monitoring_started() -> bool:
    """서버 프로세스에서 예약 감시 스레드를 한 번만 시작합니다."""
    global _monitor_thread
    with _monitor_lock:
        if _monitor_thread and _monitor_thread.is_alive():
            return False
        _monitor_thread = threading.Thread(target=_monitor_loop, name="medo-monitor", daemon=True)
        _monitor_thread.start()
        return True
