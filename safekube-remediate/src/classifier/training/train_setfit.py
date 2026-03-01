"""Train the SetFit few-shot classifier on labeled incident data."""

import json
import os
from datasets import Dataset
from setfit import SetFitModel, SetFitTrainer
from sklearn.metrics import classification_report, f1_score
from sklearn.model_selection import train_test_split


def train(
    data_path: str = "data/training/labeled_incidents.json",
    model_output_path: str = "data/models/setfit",
    base_model: str = "sentence-transformers/all-MiniLM-L6-v2",
    test_size: float = 0.2,
):
    """Train SetFit classifier and evaluate."""
    print(f"Loading training data from {data_path}...")
    with open(data_path) as f:
        data = json.load(f)

    texts = [item["text"] for item in data]
    labels = [item["label"] for item in data]

    # Create label mapping
    unique_labels = sorted(set(labels))
    label2id = {label: i for i, label in enumerate(unique_labels)}
    id2label = {i: label for label, i in label2id.items()}
    numeric_labels = [label2id[l] for l in labels]

    print(f"Classes: {unique_labels}")
    print(f"Total examples: {len(texts)}")

    # Split into train/test
    train_texts, test_texts, train_labels, test_labels = train_test_split(
        texts, numeric_labels, test_size=test_size, random_state=42, stratify=numeric_labels
    )

    print(f"Train: {len(train_texts)}, Test: {len(test_texts)}")

    # Create HuggingFace datasets
    train_dataset = Dataset.from_dict({"text": train_texts, "label": train_labels})
    test_dataset = Dataset.from_dict({"text": test_texts, "label": test_labels})

    # Load base model
    print(f"Loading base model: {base_model}...")
    model = SetFitModel.from_pretrained(base_model)

    # Train
    trainer = SetFitTrainer(
        model=model,
        train_dataset=train_dataset,
        eval_dataset=test_dataset,
        num_iterations=20,
        num_epochs=1,
        batch_size=16,
        column_mapping={"text": "text", "label": "label"},
    )

    print("Training...")
    trainer.train()

    # Evaluate
    print("\nEvaluating...")
    predictions = model.predict(test_texts)
    predictions = [int(p) for p in predictions]

    # Classification report
    target_names = [id2label[i] for i in range(len(unique_labels))]
    report = classification_report(test_labels, predictions, target_names=target_names)
    print("\nClassification Report:")
    print(report)

    f1 = f1_score(test_labels, predictions, average="weighted")
    print(f"Weighted F1 Score: {f1:.4f}")

    # Save model
    os.makedirs(model_output_path, exist_ok=True)
    model.save_pretrained(model_output_path)

    # Save label mapping
    label_mapping = {"label2id": label2id, "id2label": {str(k): v for k, v in id2label.items()}}
    with open(os.path.join(model_output_path, "label_mapping.json"), "w") as f:
        json.dump(label_mapping, f, indent=2)

    print(f"\nModel saved to {model_output_path}")
    print(f"Label mapping saved to {model_output_path}/label_mapping.json")

    return f1


if __name__ == "__main__":
    train()