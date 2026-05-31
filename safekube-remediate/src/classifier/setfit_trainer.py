"""
SetFit trainer for SafeKube fault classification.
Usage: python -m src.classifier.setfit_trainer
"""
import csv
import json
from collections import Counter
from pathlib import Path

import pandas as pd
from datasets import Dataset
from setfit import SetFitModel, Trainer, TrainingArguments
from sklearn.metrics import classification_report, confusion_matrix
from sklearn.preprocessing import LabelEncoder


CSV_PATH = Path("data/dataset/training/training_data_enhanced.csv")
MODEL_OUTPUT = Path("checkpoints/setfit-fault-classifier")
RESULTS_OUTPUT = Path("data/evaluation/setfit_results.json")


def load_data():
    rows = []
    with open(CSV_PATH) as f:
        for row in csv.DictReader(f):
            text = row["text"].strip()
            label = row["fault_type"].strip()
            split = row["split"].strip()
            if text and label:
                rows.append({"text": text, "label": label, "split": split})
    return rows


def main():
    print("Loading data...")
    rows = load_data()
    print(f"  Total rows: {len(rows)}")

    train_rows = [r for r in rows if r["split"] == "train"]
    test_rows  = [r for r in rows if r["split"] == "test"]
    print(f"  Train: {len(train_rows)}, Test: {len(test_rows)}")

    label_counts = Counter(r["label"] for r in train_rows)
    print(f"  Fault types: {len(label_counts)}")
    print(f"  Min samples per class: {min(label_counts.values())}")

    # Encode labels to integers
    le = LabelEncoder()
    all_labels = [r["label"] for r in rows]
    le.fit(all_labels)

    train_texts  = [r["text"] for r in train_rows]
    train_labels = le.transform([r["label"] for r in train_rows]).tolist()
    test_texts   = [r["text"] for r in test_rows]
    test_labels  = le.transform([r["label"] for r in test_rows]).tolist()

    train_dataset = Dataset.from_dict({"text": train_texts, "label": train_labels})
    test_dataset  = Dataset.from_dict({"text": test_texts,  "label": test_labels})

    print("\nLoading SetFit model...")
    model = SetFitModel.from_pretrained(
        "sentence-transformers/all-MiniLM-L6-v2",
        labels=list(le.classes_),
    )

    args = TrainingArguments(
        output_dir=str(MODEL_OUTPUT),
        num_epochs=3,
        batch_size=16,
        num_iterations=20,
        evaluation_strategy="epoch",
        save_strategy="epoch",
        load_best_model_at_end=True,
    )

    trainer = Trainer(
        model=model,
        args=args,
        train_dataset=train_dataset,
        eval_dataset=test_dataset,
        metric="accuracy",
    )

    print("\nTraining...")
    trainer.train()

    print("\nEvaluating...")
    metrics = trainer.evaluate()
    print(f"  Accuracy: {metrics}")

    # Detailed classification report
    preds = model.predict(test_texts)
    pred_labels = le.inverse_transform(preds)
    true_labels = [r["label"] for r in test_rows]

    report = classification_report(true_labels, pred_labels, output_dict=True)
    print("\nClassification Report:")
    print(classification_report(true_labels, pred_labels))

    # Save results
    RESULTS_OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with open(RESULTS_OUTPUT, "w") as f:
        json.dump({
            "accuracy": metrics,
            "classification_report": report,
            "num_train": len(train_rows),
            "num_test": len(test_rows),
            "num_classes": len(label_counts),
        }, f, indent=2)

    print(f"\nModel saved to: {MODEL_OUTPUT}")
    print(f"Results saved to: {RESULTS_OUTPUT}")

    # Save label encoder classes
    MODEL_OUTPUT.mkdir(parents=True, exist_ok=True)
    with open(MODEL_OUTPUT / "label_classes.json", "w") as f:
        json.dump(list(le.classes_), f, indent=2)
    print("Label classes saved.")


if __name__ == "__main__":
    main()
