"""FastAPI router for learning service."""

from datetime import datetime, timezone
from fastapi import APIRouter
from src.common.schemas import HealthResponse
from src.learning.store import LearningStore
from src.learning.drift_detector import DriftDetector
from src.learning.feedback import FeedbackEngine

router = APIRouter(prefix="/learning", tags=["learning"])
store = LearningStore()
drift_detector = DriftDetector()
feedback = FeedbackEngine()


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return HealthResponse(status="ok", component="learning-store", timestamp=datetime.now(timezone.utc))


@router.get("/stats")
async def get_stats():
    return await store.get_overall_stats()


@router.get("/drift")
async def check_drift():
    return await drift_detector.check_drift()


@router.get("/demotions")
async def get_demotions():
    return await feedback.get_runbook_demotion_list()


@router.get("/retraining")
async def check_retraining():
    return await feedback.get_retraining_candidates()