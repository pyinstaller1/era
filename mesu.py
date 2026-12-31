"""
공통 자동매수·대주매도 모듈.

전략별 코드 또는 사용자가 실행하는 화면에서 이 모듈을 호출하고,
실제 증권사 주문은 account.place_order()에 위임합니다.
익절·손절 설정이 있으면 실제 체결통보를 기준으로 후속 주문을 처리합니다.
"""

from __future__ import annotations

from typing import Any, Iterable
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from zoneinfo import ZoneInfo
import threading
import time

import account

KST = ZoneInfo("Asia/Seoul")
_fill_workers: dict[str, "_FillNoticeWorker"] = {}
_fill_workers_lock = threading.Lock()


def _hoga_tick(price: int) -> int:
    if price < 2_000: return 1
    if price < 5_000: return 5
    if price < 20_000: return 10
    if price < 50_000: return 50
    if price < 200_000: return 100
    if price < 500_000: return 500
    return 1_000


def _nearest_hoga_price(raw_price: Decimal) -> int:
    price = max(Decimal("1"), raw_price)
    for _ in range(20):
        base = int(price)
        tick = _hoga_tick(base)
        units = (price / Decimal(tick)).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        adjusted = max(tick, int(units) * tick)
        if _hoga_tick(adjusted) == tick:
            return adjusted
        price = Decimal(adjusted)
    return int(price)


def _target_prices(fill_price: int, take_profit_pct: Decimal, stop_loss_pct: Decimal | None, is_short: bool) -> tuple[int, int]:
    base = Decimal(fill_price)
    if is_short:
        tp_raw = base * (Decimal("1") - take_profit_pct / Decimal("100"))
        sl_raw = base * (Decimal("1") + (stop_loss_pct or Decimal("0")) / Decimal("100"))
    else:
        tp_raw = base * (Decimal("1") + take_profit_pct / Decimal("100"))
        sl_raw = base * (Decimal("1") - (stop_loss_pct or Decimal("0")) / Decimal("100"))
    tp = _nearest_hoga_price(tp_raw)
    sl = _nearest_hoga_price(sl_raw) if stop_loss_pct is not None else 0
    return tp, sl


def _fill_datetime(execution_time: str) -> datetime:
    digits = "".join(ch for ch in str(execution_time or "") if ch.isdigit())
    digits = digits[:6].ljust(6, "0")
    now = datetime.now(KST)
    return now.replace(hour=int(digits[:2]), minute=int(digits[2:4]), second=int(digits[4:6]), microsecond=0).replace(tzinfo=None)


class _FillNoticeWorker:
    """주문체결 통보를 받아 실제 체결 건별 익절·손절 처리를 수행합니다."""
    def __init__(self, account_id: str):
        self.account_id = account_id
        self.ws = account.get_shared_kis_websocket(account_id, "mesu-fill")
        self.ws.subscribe_fill_notice()
        self.lock = threading.RLock()
        self.orders: dict[str, dict[str, Any]] = {}
        self.orphans: list[dict[str, Any]] = []
        self.seen: set[str] = set()
        self.thread = threading.Thread(target=self._run, name=f"mesu-fill-{account_id}", daemon=True)
        self.thread.start()

    def register(self, order_no: str, config: dict[str, Any]) -> None:
        order_no = str(order_no or "").strip()
        if not order_no:
            return
        with self.lock:
            self.orders[order_no] = dict(config)
            waiting = [e for e in self.orphans if str(e.get("order_no") or "").strip() == order_no]
            self.orphans = [e for e in self.orphans if str(e.get("order_no") or "").strip() != order_no]
        for event in waiting:
            self._handle(event, config)

    def _run(self) -> None:
        while True:
            try:
                event = self.ws.receive(timeout=1.0)
                if not event or event.get("type") != "fill_notice" or not event.get("is_fill") or event.get("is_rejected"):
                    continue
                order_no = str(event.get("order_no") or "").strip()
                if not order_no:
                    continue
                with self.lock:
                    config = self.orders.get(order_no)
                    if config is None:
                        self.orphans.append(dict(event))
                        self.orphans = self.orphans[-300:]
                        continue
                self._handle(event, config)
            except Exception as exc:
                print(f"[mesu 체결통보] {self.account_id}: {exc}")
                time.sleep(1)

    def _handle(self, event: dict[str, Any], config: dict[str, Any]) -> None:
        order_no = str(event.get("order_no") or "").strip()
        code = str(event.get("stock_code") or "").strip().zfill(6)
        if code != str(config.get("stock_code") or "").zfill(6):
            return
        expected_side = "01" if config.get("is_short") else "02"
        if str(event.get("side") or "").strip() != expected_side:
            return
        qty = int(event.get("execution_quantity") or 0)
        fill_price = int(event.get("execution_price") or 0)
        if qty <= 0 or fill_price <= 0:
            return
        event_key = "|".join((order_no, code, str(event.get("execution_time") or ""), str(qty), str(fill_price), expected_side))
        with self.lock:
            if event_key in self.seen:
                return
            # 주문 API는 재전송하지 않으므로 같은 체결통보의 중복 처리도 차단합니다.
            self.seen.add(event_key)

        tp_pct = config["take_profit_pct"]
        sl_pct = config.get("stop_loss_pct")
        is_short = bool(config.get("is_short"))
        tp_price, sl_price = _target_prices(fill_price, tp_pct, sl_pct, is_short)
        loan_date = str(event.get("loan_date") or config.get("loan_date") or "").replace("-", "").strip()

        if sl_pct is not None:
            import db
            import medo
            if is_short and not loan_date:
                raise RuntimeError(f"{code}: 대주 체결의 대출일자를 확인할 수 없어 예약매도를 등록하지 못했습니다.")
            buy_datetime = None if is_short else _fill_datetime(str(event.get("execution_time") or ""))
            reserve_id = db.insert_tb_medo(
                account_id=self.account_id,
                stock_code=code,
                stock_name=str(config.get("stock_name") or code),
                reserve_qty=qty,
                take_profit_price=tp_price,
                stop_loss_price=sl_price,
                strategy=str(config.get("strategy") or "") or None,
                position_type="short" if is_short else "normal",
                loan_date=loan_date or None,
                buy_datetime=buy_datetime,
                verbose=False,
            )
            if not reserve_id:
                raise RuntimeError(f"{code}: 예약매도 DB 등록 실패 (체결 {qty}주)")
            medo.start_reservation(int(reserve_id))
            medo.ensure_monitoring_started()
            print(f"[mesu 예약매도] {code} {qty}주 체결가 {fill_price:,}원 / 익절 {tp_price:,}원 / 손절 {sl_price:,}원")
            return

        # 익절률만 입력한 경우: 체결 건마다 익절 지정가를 한 번만 접수합니다.
        if is_short:
            if not loan_date:
                raise RuntimeError(f"{code}: 대주 체결의 대출일자를 확인할 수 없어 익절 주문을 넣지 못했습니다.")
            placed = account.place_order(
                account_id=self.account_id, stock_code=code, side="buy", quantity=qty,
                price_type="limit", price=tp_price, order_type="loan_repay", loan_date=loan_date,
            )
        else:
            placed = account.place_order(
                account_id=self.account_id, stock_code=code, side="sell", quantity=qty,
                price_type="limit", price=tp_price, order_type="normal",
            )
        if not placed or not placed.get("success"):
            raise RuntimeError(f"{code}: 익절 지정가 주문 접수 실패: {(placed or {}).get('message', '결과 확인 불가')}")
        print(f"[mesu 익절 1회 주문] {code} {qty}주 체결가 {fill_price:,}원 / 익절 주문가 {tp_price:,}원 / 주문번호 {placed.get('order_no', '')}")


def _get_fill_worker(account_id: str) -> _FillNoticeWorker:
    with _fill_workers_lock:
        worker = _fill_workers.get(account_id)
        if worker is None:
            worker = _FillNoticeWorker(account_id)
            _fill_workers[account_id] = worker
        return worker


def place_buy_orders(
    account_id: str,
    stocks: Iterable[dict[str, Any]],
    *,
    quantity: int = 1,
    price_type: str = "market",
    price: int | None = None,
    order_type: str = "normal",
    strategy: str = "",
    side: str = "buy",
    period_medo_enabled: bool = False,
    period_medo_days: int | None = None,
    take_profit_pct: Decimal | None = None,
    stop_loss_pct: Decimal | None = None,
) -> dict[str, Any]:
    """
    여러 종목의 매수 주문을 순차적으로 실행합니다.

    Args:
        account_id: account.py에서 사용하는 계좌 ID (예: hantu001)
        stocks: 종목 목록. 각 항목은 stock_code 또는 code를 포함해야 하며,
                stock_name/name, quantity, price_type, price는 선택적으로 지정 가능
        quantity: 종목별 기본 주문 수량
        price_type: 기본 가격유형 ('market' 또는 'limit')
        price: 기본 지정가. 시장가이면 None
        order_type: 매수는 'normal' 또는 'loan_repay', 대주매도는 'loan'
        strategy: 전략명. 없으면 빈 문자열. 주문 API에는 전달하지 않고 결과에 보존

    Returns:
        전체 요약과 종목별 주문 결과를 담은 dict.
        한 종목에서 오류가 발생해도 다음 종목 주문을 계속합니다.
    """
    account_id = str(account_id or "").strip()
    if not account_id:
        raise ValueError("계좌를 선택해 주세요.")
    if price_type not in ("market", "limit"):
        raise ValueError("가격유형은 market 또는 limit이어야 합니다.")
    side = str(side or "buy").strip().lower()
    if side not in ("buy", "sell"):
        raise ValueError("주문 방향은 buy 또는 sell이어야 합니다.")
    allowed_order_types = ("normal", "loan_repay") if side == "buy" else ("loan",)
    if order_type not in allowed_order_types:
        raise ValueError("매수는 normal/loan_repay, 대주매도는 loan 주문유형만 가능합니다.")
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity < 1:
        raise ValueError("주문 수량은 1주 이상 정수여야 합니다.")
    if price_type == "limit" and (
        not isinstance(price, int) or isinstance(price, bool) or price < 1
    ):
        raise ValueError("지정가 주문에는 1원 이상의 가격이 필요합니다.")

    if period_medo_enabled and (not isinstance(period_medo_days, int) or isinstance(period_medo_days, bool) or period_medo_days < 0):
        raise ValueError("기간 만료 매도 일수는 0 이상의 정수여야 합니다.")
    if stop_loss_pct is not None and take_profit_pct is None:
        raise ValueError("손절가를 입력하려면 익절가도 입력하세요.")
    for label, value in (("익절률", take_profit_pct), ("손절률", stop_loss_pct)):
        if value is not None and (not isinstance(value, Decimal) or not value.is_finite() or value <= 0 or value > 100 or value.as_tuple().exponent < -2):
            raise ValueError(f"{label}는 0 초과 100 이하, 소수점 둘째 자리까지 입력해야 합니다.")

    stock_list = list(stocks or [])
    if not stock_list:
        raise ValueError("매수할 종목을 하나 이상 선택해 주세요.")
    fill_worker = _get_fill_worker(account_id) if take_profit_pct is not None else None

    results: list[dict[str, Any]] = []

    for item in stock_list:
        if not isinstance(item, dict):
            results.append({
                "success": False,
                "stock_code": "",
                "stock_name": "",
                "message": "종목 정보 형식이 올바르지 않습니다.",
                "strategy": strategy,
            })
            continue

        code = str(item.get("stock_code") or item.get("code") or "").strip().zfill(6)
        name = str(item.get("stock_name") or item.get("name") or code).strip()
        item_quantity = item.get("quantity", quantity)
        item_price_type = item.get("price_type", price_type)
        item_price = item.get("price", price)

        try:
            if not code or not code.isdigit() or len(code) != 6:
                raise ValueError("종목코드는 숫자 6자리여야 합니다.")
            if (
                not isinstance(item_quantity, int)
                or isinstance(item_quantity, bool)
                or item_quantity < 1
            ):
                raise ValueError("주문 수량은 1주 이상 정수여야 합니다.")
            if item_price_type not in ("market", "limit"):
                raise ValueError("가격유형은 market 또는 limit이어야 합니다.")
            if item_price_type == "limit" and (
                not isinstance(item_price, int)
                or isinstance(item_price, bool)
                or item_price < 1
            ):
                raise ValueError("지정가 주문에는 1원 이상의 가격이 필요합니다.")

            if side == "sell" and order_type == "loan":
                # 대주 신규 매도: 최신 호가의 매도 1~3호가를 차례로 시도합니다.
                # 증권사의 명시적 주문 거절은 사유와 관계없이 다음 호가로 재시도하고,
                # 네트워크/타임아웃 등 접수 여부 불명확 오류는 재전송하지 않습니다.
                last_rejection = None
                order_result = None
                for level in (1, 2, 3):
                    hoga_result = account.get_stock_hoga(account_id, code)
                    ask_level = (hoga_result.get("ask") or {}).get(str(level)) or {}
                    ask_price = ask_level.get("price")
                    if not isinstance(ask_price, int) or isinstance(ask_price, bool) or ask_price < 1:
                        last_rejection = RuntimeError(f"매도 {level}호가를 조회할 수 없습니다.")
                        continue
                    try:
                        candidate = account.place_order(
                            account_id=account_id,
                            stock_code=code,
                            side="sell",
                            quantity=item_quantity,
                            price_type="limit",
                            price=ask_price,
                            order_type="loan",
                            loan_date=str(item.get("loan_date") or ""),
                        )
                    except RuntimeError as exc:
                        # 증권사 API가 RuntimeError로 명시 거절한 경우 다음 호가로 이동
                        last_rejection = exc
                        continue

                    candidate = dict(candidate) if isinstance(candidate, dict) else {
                        "success": False,
                        "message": "주문 함수에서 올바르지 않은 결과가 반환되지 않았습니다.",
                    }
                    if candidate.get("success") is True:
                        order_result = candidate
                        order_result["attempted_ask_level"] = level
                        break
                    if candidate.get("order_status") == "rejected":
                        last_rejection = RuntimeError(
                            candidate.get("message") or f"매도 {level}호가 주문이 거절되었습니다."
                        )
                        continue
                    # 명시적 거절이 아닌 결과는 접수 여부가 불명확하므로 재주문 금지
                    order_result = candidate
                    break

                if order_result is None:
                    order_result = {
                        "success": False,
                        "order_status": "rejected",
                        "message": str(last_rejection or "매도 1~3호가 주문이 모두 거절되었습니다."),
                    }
            else:
                order_result = account.place_order(
                    account_id=account_id,
                    stock_code=code,
                    side=side,
                    quantity=item_quantity,
                    price_type=item_price_type,
                    price=item_price if item_price_type == "limit" else None,
                    order_type=order_type,
                    loan_date=str(item.get("loan_date") or ""),
                )

            result = dict(order_result) if isinstance(order_result, dict) else {
                "success": False,
                "message": "주문 함수에서 올바르지 않은 결과가 반환되었습니다.",
            }
            result["stock_code"] = result.get("stock_code") or code
            result["stock_name"] = name
            result["strategy"] = strategy
            if fill_worker is not None and result.get("success") is True and result.get("order_no"):
                fill_worker.register(str(result["order_no"]), {
                    "stock_code": code,
                    "stock_name": name,
                    "is_short": side == "sell" and order_type == "loan",
                    "loan_date": str(item.get("loan_date") or "").strip(),
                    "take_profit_pct": take_profit_pct,
                    "stop_loss_pct": stop_loss_pct,
                    "strategy": strategy,
                })
            if period_medo_enabled and result.get("success") is True and result.get("order_no"):
                import db
                import period_medo
                position_type = "loan" if side == "sell" and order_type == "loan" else "normal"
                loan_date = str(item.get("loan_date") or "").strip() or None
                if position_type == "loan" and not loan_date:
                    result["period_medo_tracking"] = False
                    result["period_medo_message"] = "대주 대출일자가 없어 기간 만료 추적을 등록하지 못했습니다."
                else:
                    tracked = db.insert_tb_period_medo_source(
                        account_id, str(result["order_no"]), code, name,
                        position_type, period_medo_days, loan_date=loan_date, verbose=False)
                    result["period_medo_tracking"] = bool(tracked)
                    if tracked: period_medo.ensure_monitoring_started()
                    else: result["period_medo_message"] = "기간 만료 체결 추적 DB 등록 실패"
            results.append(result)

        except Exception as exc:
            results.append({
                "success": False,
                "account_id": account_id,
                "stock_code": code,
                "stock_name": name,
                "side": side,
                "quantity": item_quantity,
                "strategy": strategy,
                "message": str(exc),
            })

    success_count = sum(1 for result in results if result.get("success") is True)
    failure_count = len(results) - success_count

    return {
        "success": failure_count == 0,
        "account_id": account_id,
        "strategy": strategy,
        "total_count": len(results),
        "success_count": success_count,
        "failure_count": failure_count,
        "results": results,
    }


def place_loan_sell_orders(
    account_id: str,
    stocks: Iterable[dict[str, Any]],
    *,
    quantity: int = 1,
    strategy: str = "",
    period_medo_enabled: bool = False,
    period_medo_days: int | None = None,
    take_profit_pct: Decimal | None = None,
    stop_loss_pct: Decimal | None = None,
) -> dict[str, Any]:
    """여러 종목에 대해 매도 1~3호가 지정가로 대주 신규 매도를 실행합니다."""
    return place_buy_orders(
        account_id=account_id,
        stocks=stocks,
        quantity=quantity,
        price_type="limit",
        price=1,
        order_type="loan",
        strategy=strategy,
        side="sell",
        period_medo_enabled=period_medo_enabled,
        period_medo_days=period_medo_days,
        take_profit_pct=take_profit_pct,
        stop_loss_pct=stop_loss_pct,
    )
