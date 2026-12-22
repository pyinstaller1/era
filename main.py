from pathlib import Path
import os
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import text
import db
from router import router

BASE_DIR = Path(__file__).resolve().parent

app = FastAPI(title="Stock System")

static_dir = BASE_DIR / "static"
if static_dir.exists():
    app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

app.include_router(router)


@app.get("/railway")
def railway():
    return {"status": "ok"}


@app.get("/railway/db")
def railway_db():
    try:
        with db.engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return {"status": "ok", "db": "connected"}
    except Exception as exc:
        return JSONResponse(
            status_code=503,
            content={"status": "error", "db": "disconnected", "detail": str(exc)},
        )



@app.on_event("startup")
async def startup_event():
    db.test_db_ping()
    db.test_raw_db_ping()
    

if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("PORT", "8000"))
    uvicorn.run("main:app", host="0.0.0.0", port=port)
    
