"""001 전략 설정 및 종목 선정 모듈.

화면에서 체크한 종목 목록을 전달받아 전략 대상 종목을 선정합니다.
실제 주문과 체결 후 매도 관리는 자동매매 실행부에서 담당합니다.
"""

# ============================================================
# 001 전략 설정
# ============================================================

MAX_STOCK_COUNT = 5       # 종목 선정 개수 (5종목)
BUY_QUANTITY = 1          # 종목별 매수 수량 (1주)
TAKE_PROFIT_PCT = 5.0     # 익절률(%) (5.0%)
STOP_LOSS_PCT = 3.0       # 손절률(%) (3.0%)
HOLDING_DAYS = 10         # 기간매도 기준일 (10일)


# ============================================================
# 전략 설정값 반환
# ============================================================

def get_strategy_config() -> dict:
    """라우터와 자동매매 실행부에서 사용할 001 전략 설정값을 반환합니다."""
    return {
        "strategy_id": "001",
        "strategy_name": "001전략",
        "max_stock_count": MAX_STOCK_COUNT,
        "buy_quantity": BUY_QUANTITY,
        "take_profit_pct": TAKE_PROFIT_PCT,
        "stop_loss_pct": STOP_LOSS_PCT,
        "holding_days": HOLDING_DAYS,
    }


# ============================================================
# 종목 선정
# ============================================================

def select_stocks(selected_stocks: list) -> list[dict]:
    """화면에서 체크한 종목 중 최대 5개를 화면 전달 순서대로 선정합니다.

    Args:
        selected_stocks: [{"code": "005930", "name": "삼성전자"}, ...]

    Returns:
        중복 및 잘못된 종목코드를 제외한 최대 MAX_STOCK_COUNT개 목록.
    """
    if not isinstance(selected_stocks, list):
        raise ValueError("선택 종목 목록은 리스트여야 합니다.")

    result = []
    seen_codes = set()

    for item in selected_stocks:
        if not isinstance(item, dict):
            continue

        code = str(item.get("code") or item.get("stock_code") or "").strip()
        code = code.zfill(6) if code.isdigit() else code
        if len(code) != 6 or not code.isdigit() or code in seen_codes:
            continue

        name = str(item.get("name") or item.get("stock_name") or code).strip()
        result.append({"code": code, "name": name or code, "loan_date": str(item.get("loan_date") or "").strip()})
        seen_codes.add(code)

        if len(result) >= MAX_STOCK_COUNT:
            break

    return result


# ============================================================
# 자동매매 실행
# ============================================================

def execute_strategy(account_id: str, selected_stocks: list, mode: str = "buy") -> dict:
    """선정 종목을 순서대로 매수하고 기존 체결 후 매도 관리에 연결합니다.

    각 종목 주문 직전에 주문가능현금과 현재가를 다시 조회합니다.
    현금 부족, 시세/잔고 조회 실패, 주문 거절 및 예외 등 어떤 개별 종목
    오류가 발생해도 해당 종목만 실패로 기록하고 다음 종목을 계속 처리합니다.
    실제 체결 이후 익절·손절은 mesu 체결통보 워커가, 기간매도는
    period_medo 모니터가 기존 로직으로 관리합니다.
    """
    from decimal import Decimal

    import account
    import mesu

    account_id = str(account_id or "").strip()
    if not account_id:
        raise ValueError("자동매매 계좌를 선택해 주세요.")

    stocks = select_stocks(selected_stocks)
    if not stocks:
        raise ValueError("자동매매할 종목을 하나 이상 선택해 주세요.")

    mode = str(mode or "buy").strip().lower()
    if mode not in ("buy", "sell"):
        raise ValueError("매수 또는 매도 라디오를 선택해 주세요.")

    results = []
    for index, stock in enumerate(stocks, start=1):
        code = stock["code"]
        name = stock["name"]

        try:
            if mode == "buy":
                # 매수는 주문 직전에 종목별 주문가능현금을 확인합니다.
                balance = account.get_account_balance(account_id)
                if not balance or not balance.get("success"):
                    raise RuntimeError((balance or {}).get("error") or "계좌 잔고 조회 실패")

                cash = (balance.get("account") or {}).get("cash")
                if cash is None:
                    cash = account._get_orderable_cash(account_id, code)
                cash = Decimal(str(cash))

                quote = account.get_stock_hoga(account_id, code)
                if not quote or not quote.get("success"):
                    raise RuntimeError((quote or {}).get("error") or f"{name} 현재가 조회 실패")
                current_price = int(quote.get("current_price") or 0)
                if current_price <= 0:
                    raise RuntimeError(f"{name} 현재가를 확인할 수 없습니다.")

                required_cash = Decimal(current_price) * BUY_QUANTITY
                if cash < required_cash:
                    raise RuntimeError(
                        f"주문가능현금 부족: 보유 {cash:,.0f}원 / "
                        f"예상 주문금액 {required_cash:,.0f}원"
                    )

                order_result = mesu.place_buy_orders(
                    account_id=account_id,
                    stocks=[stock],
                    quantity=BUY_QUANTITY,
                    price_type="market",
                    order_type="normal",
                    strategy="001전략",
                    period_medo_enabled=True,
                    period_medo_days=HOLDING_DAYS,
                    take_profit_pct=Decimal(str(TAKE_PROFIT_PCT)),
                    stop_loss_pct=Decimal(str(STOP_LOSS_PCT)),
                )
            else:
                # 매도 라디오 선택 시 전부 대주 신규 매도로 처리합니다.
                order_result = mesu.place_loan_sell_orders(
                    account_id=account_id,
                    stocks=[stock],
                    quantity=BUY_QUANTITY,
                    strategy="001전략",
                    period_medo_enabled=True,
                    period_medo_days=HOLDING_DAYS,
                    take_profit_pct=Decimal(str(TAKE_PROFIT_PCT)),
                    stop_loss_pct=Decimal(str(STOP_LOSS_PCT)),
                )

            item_results = order_result.get("results") or []
            item = dict(item_results[0]) if item_results else {
                "success": False, "message": "주문 결과가 반환되지 않았습니다."
            }
            item["sequence"] = index
            if mode == "buy":
                item["cash_before_order"] = float(cash)
                item["estimated_order_amount"] = int(required_cash)
            results.append(item)

            # 개별 주문 실패여도 다음 종목을 계속 확인합니다.
            # 주문 실패 여부는 결과 목록에 남겨 최종 요약에 반영합니다.
            continue

        except Exception as exc:
            results.append({
                "success": False,
                "sequence": index,
                "stock_code": code,
                "stock_name": name,
                "message": str(exc),
            })
            # 오류가 난 종목만 건너뛰고 다음 종목으로 진행합니다.
            continue

    success_count = sum(1 for item in results if item.get("success") is True)
    failure_count = len(results) - success_count
    return {
        "success": failure_count == 0 and success_count == len(stocks),
        "strategy_id": "001",
        "strategy_name": "001전략",
        "mode": mode,
        "order_side": "일반 매수" if mode == "buy" else "대주 신규 매도",
        "account_id": account_id,
        "selected_count": len(stocks),
        "processed_count": len(results),
        "success_count": success_count,
        "failure_count": failure_count,
        "results": results,
    }
