import urllib.request
import urllib.error

BASE_URL = "http://127.0.0.1:8000"

for path in [
    "/back_macd",
    "/back_macd_data",
    "/back_macd_detail",
]:
    url = BASE_URL + path

    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            print(path, "->", response.status)
            print(response.read().decode("utf-8")[:300])

    except urllib.error.HTTPError as e:
        print(path, "->", e.code)
        print(e.read().decode("utf-8")[:300])

    except Exception as e:
        print(path, "-> 오류:", e)
