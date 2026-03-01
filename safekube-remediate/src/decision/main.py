"""Decision Engine service."""

import uvicorn
from fastapi import FastAPI
from src.common.logger import get_logger
from src.decision.router import router

logger = get_logger("decision.main")

app = FastAPI(title="SafeKube Decision Engine", version="0.1.0")
app.include_router(router)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8003)