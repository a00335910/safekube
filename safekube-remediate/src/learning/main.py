"""Learning Store service."""

import uvicorn
from fastapi import FastAPI
from src.learning.router import router

app = FastAPI(title="SafeKube Learning Store", version="0.1.0")
app.include_router(router)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8004)