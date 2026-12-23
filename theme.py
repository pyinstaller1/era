import time
import requests

try:
    from api.db import create_tb_theme, insert_tb_theme
except Exception:
    from db import create_tb_theme, insert_tb_theme


HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/148.0.0.0 Safari/537.36"
    ),
    "Referer": "https://stock.naver.com/market/stock/kr/theme",
    "Accept": "application/json, text/plain, */*",
}


def _fetch_all_themes() -> list[dict]:
    """Npay 증권 랭킹 API를 순회해 전체 테마 목록을 수집합니다."""
    base_url = "https://stock.naver.com/api/stockSecurity/rankings/v2/domestic/themes"
    themes = []
    seen_codes = set()
    cursor = None

    while True:
        params = {
            "sortType": "changeRate",
            "size": 100,
            "period": "daily",
        }
        if cursor:
            params["cursor"] = cursor

        res = requests.get(base_url, params=params, headers=HEADERS, timeout=15)
        res.raise_for_status()
        data = res.json()

        items = data.get("items") or []
        if not items:
            break

        added = 0
        for item in items:
            t_code = str(item.get("code") or "").strip()
            t_name = str(item.get("name") or "").strip()
            if t_code and t_name and t_code not in seen_codes:
                seen_codes.add(t_code)
                themes.append({"code": t_code, "name": t_name})
                added += 1

        has_next = bool(data.get("hasNext"))
        next_cursor = (
            data.get("nextCursor")
            or data.get("cursor")
            or (items[-1].get("cursor") if isinstance(items[-1], dict) else None)
        )
        if not has_next or not next_cursor or added == 0 or next_cursor == cursor:
            break

        cursor = next_cursor
        time.sleep(0.2)

    return themes


def _fetch_theme_stocks(theme_code: str, theme_name: str) -> list[dict]:
    """특정 테마 ID의 편입 종목 목록을 수집합니다."""
    url = f"https://stock.naver.com/api/domestic/market/theme/{theme_code}/stocklist"
    stocks = []
    cursor = None
    page = 1

    while True:
        params = {
            "sortType": "tradingValue",
            "sortDirection": "desc",
            "size": 100,
        }
        if cursor:
            params["cursor"] = cursor
        elif page > 1:
            params["page"] = page

        res = requests.get(
            url,
            params=params,
            headers={**HEADERS, "Referer": f"https://stock.naver.com/market/stock/kr/theme/{theme_code}"},
            timeout=15,
        )
        res.raise_for_status()
        data = res.json()

        items = data.get("items") or []
        if not items:
            break

        for item in items:
            code = str(item.get("itemCode") or item.get("code") or "").strip()
            name = str(item.get("itemName") or item.get("name") or "").strip()
            if not code or not name:
                continue
            if code.isdigit():
                code = code.zfill(6)
            stocks.append({
                "code": code,
                "name": name,
                "theme": theme_name,
            })

        has_next = bool(data.get("hasNext"))
        next_cursor = data.get("nextCursor") or data.get("cursor")
        if not has_next:
            break

        if next_cursor and next_cursor != cursor:
            cursor = next_cursor
        else:
            page += 1
        time.sleep(0.15)

    return stocks


def get_theme():
    create_tb_theme(verbose=True)

    print("테마 목록을 수집하는 중입니다...")
    themes = _fetch_all_themes()
    total = len(themes)
    print(f"총 {total}개의 테마를 찾았습니다. 편입 종목을 수집합니다.")

    list_theme = []
    for idx, t in enumerate(themes, start=1):
        t_code = t["code"]
        t_name = t["name"]
        print(f"[{idx}/{total}] 수집 중: {t_name} ({t_code})")
        try:
            rows = _fetch_theme_stocks(t_code, t_name)
            list_theme.extend(rows)
        except Exception as e:
            print(f"에러 발생 ({t_name} / {t_code}): {e}")
        time.sleep(0.15)

    insert_tb_theme(list_theme, verbose=True)
    print("\n[완료] 테마 DB 적재가 완료되었습니다.")


if __name__ == "__main__":
    get_theme()
