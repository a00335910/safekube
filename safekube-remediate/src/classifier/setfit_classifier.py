"""SetFit-based incident classifier for production inference."""

import json
import os
from setfit import SetFitModel
from src.common.logger import get_logger
from src.common.config import settings

logger = get_logger("classifier.setfit")


class SetFitClassifier:
    """Wraps the trained SetFit model for incident classification."""

    def __init__(self, model_path: str = None):
        self.model_path = model_path or settings.classifier_model_path
        self.model = None
        self.label2id = {}
        self.id2label = {}
        self._loaded = False

    def load(self):
        """Load the trained model and label mapping."""
        if self._loaded:
            return

        logger.info(f"Loading SetFit model from {self.model_path}", extra={"incident_id": None})

        self.model = SetFitModel.from_pretrained(self.model_path)

        mapping_path = os.path.join(self.model_path, "label_mapping.json")
        with open(mapping_path) as f:
            mapping = json.load(f)
        self.label2id = mapping["label2id"]
        self.id2label = {int(k): v for k, v in mapping["id2label"].items()}

        self._loaded = True
        logger.info(f"Model loaded. Classes: {list(self.label2id.keys())}", extra={"incident_id": None})

    def classify(self, incident_text: str) -> dict:
        """Classify an incident and return prediction with confidence.

        Args:
            incident_text: Concatenated incident signals
                (event_types + log_lines + pod_status_reason + termination_reason)

        Returns:
            dict with: predicted_type, confidence, top_3
        """
        if not self._loaded:
            self.load()

        # Get prediction probabilities
        probabilities = self.model.predict_proba([incident_text])[0]

        # Sort by probability
        indexed_probs = [(i, float(p)) for i, p in enumerate(probabilities)]
        indexed_probs.sort(key=lambda x: x[1], reverse=True)

        top_prediction = indexed_probs[0]
        predicted_type = self.id2label[top_prediction[0]]
        confidence = top_prediction[1]

        top_3 = [
            {"type": self.id2label[idx], "confidence": round(prob, 4)}
            for idx, prob in indexed_probs[:3]
        ]

        return {
            "predicted_type": predicted_type,
            "confidence": round(confidence, 4),
            "top_3": top_3,
            "needs_review": confidence < settings.classifier_confidence_threshold,
        }

    def format_incident_for_classification(self, incident_bundle: dict) -> str:
        """Convert an incident bundle into classifier input text."""
        event_types = ", ".join(incident_bundle.get("event_types", []))
        log_lines = " | ".join(incident_bundle.get("recent_log_lines", [])[-20:])
        pod_status = incident_bundle.get("pod_status_reason", "None")
        termination = incident_bundle.get("termination_reason", "None")

        return (
            f"event_types: {event_types} | "
            f"log_lines: {log_lines} | "
            f"pod_status_reason: {pod_status} | "
            f"termination_reason: {termination}"
        )