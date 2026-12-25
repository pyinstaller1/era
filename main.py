from pathlib import Path
import os
import sys

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent

# 실행 위치와 관계없이 이 main.py와 같은 폴더의 모듈을 우선 사용
base_dir_text = str(BASE_DIR)
if base_dir_text not in sys.path:
    sys.path.insert(0, base_dir_text)

from router import router

app = FastAPI(title="Stock System")

static_dir = BASE_DIR / "static"
if static_dir.exists():
    app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

app.include_router(router)


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8000"))
    uvicorn.run("main:app", host="0.0.0.0", port=port)
