"""Diagnosis Agent service."""

import uvicorn
from fastapi import FastAPI
from src.common.logger import get_logger
from src.diagnosis.router import router

logger = get_logger("diagnosis.main")

app = FastAPI(title="SafeKube Diagnosis Agent", version="0.1.0")
app.include_router(router)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8002)
