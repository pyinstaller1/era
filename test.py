"""한국투자증권 실전계좌 잔고의 대주 구분 필드 확인 테스트.

실행: python test.py
조회 전용이며 주문/매매 요청은 하지 않습니다.
"""

import json
import time
from pathlib import Path

import requests
from key import CONFIG

ACCOUNTS = {
    "hantu001": {"name": "한투1", "cano": "10249346", "acnt_prdt_cd": "01"},
    "hantu002": {"name": "한투2", "cano": "44628240", "acnt_prdt_cd": "01"},
}

BALANCE_PATH = "/uapi/domestic-stock/v1/trading/inquire-balance"
TIMEOUT = 30


def get_token(account_id: str) -> str:
    """hoga.py/ilbong.py와 같은 토큰 캐시·발급 방식."""
    config = CONFIG[account_id]
    token_file = Path(f"token_{account_id}.json")

    if token_file.exists():
        try:
            saved = json.loads(token_file.read_text(encoding="utf-8"))
            if saved.get("access_token") and time.time() < saved.get("expires_at", 0) - 60:
                print(f"기존 토큰 재사용: {token_file.name}")
                return saved["access_token"]
        except (OSError, ValueError, TypeError):
            pass

    # hoga.py/ilbong.py와 동일하게 json body만 전달합니다.
    response = requests.post(
        config["URL"].rstrip("/") + "/oauth2/tokenP",
        json={
            "grant_type": "client_credentials",
            "appkey": config["APP_KEY"],
            "appsecret": config["APP_SECRET"],
        },
        timeout=TIMEOUT,
    )

    if not response.ok:
        # 인증정보는 노출하지 않고 KIS의 오류 응답만 표시합니다.
        raise RuntimeError(
            f"토큰 발급 HTTP {response.status_code}: {response.text[:1000]}\n"
            f"토큰 캐시 파일이 없거나 만료되었습니다: {token_file.name}"
        )

    data = response.json()
    token = data.get("access_token")
    if not token:
        raise RuntimeError(f"토큰 응답에 access_token이 없습니다: {data}")

    expires_in = int(data.get("expires_in", 86400))
    token_file.write_text(
        json.dumps(
            {"access_token": token, "expires_at": time.time() + expires_in},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    print(f"새 토큰 저장: {token_file.name}")
    return token


def get_balance(account_id: str, token: str) -> dict:
    config = CONFIG[account_id]
    account = ACCOUNTS[account_id]
    params = {
        "CANO": account["cano"],
        "ACNT_PRDT_CD": account["acnt_prdt_cd"],
        "AFHR_FLPR_YN": "N",
        "OFL_YN": "",
        "INQR_DVSN": "02",
        "UNPR_DVSN": "01",
        "FUND_STTL_ICLD_YN": "N",
        "FNCG_AMT_AUTO_RDPT_YN": "N",
        "PRCS_DVSN": "00",
        "CTX_AREA_FK100": "",
        "CTX_AREA_NK100": "",
    }
    response = requests.get(
        config["URL"].rstrip("/") + BALANCE_PATH,
        headers={
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {token}",
            "appkey": config["APP_KEY"],
            "appsecret": config["APP_SECRET"],
            "tr_id": "TTTC8434R",
            "custtype": "P",
        },
        params=params,
        timeout=TIMEOUT,
    )
    response.raise_for_status()
    body = response.json()
    if body.get("rt_cd") != "0":
        raise RuntimeError(
            f"잔고조회 API 오류: rt_cd={body.get('rt_cd')} "
            f"msg_cd={body.get('msg_cd')} msg1={body.get('msg1')}"
        )
    return body


def main():
    for account_id, account in ACCOUNTS.items():
        print("\n" + "=" * 78)
        print(f"계좌: {account['name']} ({account_id})")
        print("=" * 78)
        try:
            token = get_token(account_id)
            body = get_balance(account_id, token)

            print("\n[계좌 요약 output2]")
            print(json.dumps(body.get("output2"), ensure_ascii=False, indent=2))

            positions = body.get("output1") or []
            print(f"\n[보유종목 output1] 총 {len(positions)}건")
            print(json.dumps(positions, ensure_ascii=False, indent=2))

            print("\n[종목별 대주/융자 관련 필드]")
            if not positions:
                print("보유종목 없음")
            keywords = ("loan", "stln", "slng", "lnd", "crdt", "융자", "대주")
            for index, item in enumerate(positions, start=1):
                print(f"\n{index}. {item.get('prdt_name', '')} ({item.get('pdno', '')})")
                print("전체 필드명:", ", ".join(item.keys()))
                matched = {
                    key: value for key, value in item.items()
                    if any(word in key.lower() for word in keywords)
                }
                print("관련 필드:", json.dumps(matched, ensure_ascii=False))

        except Exception as exc:
            print(f"[{account['name']}] 조회 실패: {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    main()
