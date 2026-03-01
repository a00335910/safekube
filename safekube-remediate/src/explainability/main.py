"""Explainability service."""

import uvicorn
from fastapi import FastAPI
from src.explainability.router import router

app = FastAPI(title="SafeKube Explainability", version="0.1.0")
app.include_router(router)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8005)