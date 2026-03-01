"""NLP Classifier service."""

import uvicorn
from fastapi import FastAPI
from src.common.logger import get_logger
from src.classifier.router import router, classifier

logger = get_logger("classifier.main")

app = FastAPI(title="SafeKube NLP Classifier", version="0.1.0")
app.include_router(router)


@app.on_event("startup")
async def startup():
    logger.info("Loading classifier model...", extra={"incident_id": None})
    classifier.load()
    logger.info("Classifier ready.", extra={"incident_id": None})


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8001)
