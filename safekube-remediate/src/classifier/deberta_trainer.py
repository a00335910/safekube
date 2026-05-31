"""
SafeKube DeBERTa-v3-base Trainer  (v4 — proper LayerNorm weight fix)
Run this on Kaggle with GPU T4 x2 accelerator.

Dataset: https://www.kaggle.com/datasets/muzaddidafaque/safekube

Root-cause of prior failures
──────────────────────────────
DeBERTa-v3 checkpoints store LayerNorm params as "gamma"/"beta" but
PyTorch LayerNorm (and newer transformers) names them "weight"/"bias".
from_pretrained() silently drops the gamma/beta keys → LayerNorm stays
at default init (weight=1, bias=0) → all backbone representations are
broken → loss ≈ 13, model predicts only majority class.

Fix: load raw checkpoint, remap keys, then load_state_dict into model.
"""

import os
import re
import numpy as np
import pandas as pd
import torch
import torch.nn as nn
from torch.utils.data import Dataset
from transformers import (
    AutoTokenizer,
    AutoConfig,
    AutoModelForSequenceClassification,
    TrainingArguments,
    Trainer,
    EarlyStoppingCallback,
)
from transformers.utils import cached_file
from sklearn.preprocessing import LabelEncoder
from sklearn.utils.class_weight import compute_class_weight
from sklearn.metrics import accuracy_score, f1_score, classification_report
import json
import warnings
warnings.filterwarnings("ignore")

# ── Config ────────────────────────────────────────────────────────────────────
MODEL_NAME   = "microsoft/deberta-v3-base"
DATASET_PATH = "/kaggle/input/safekube/training_data_enhanced.csv"
OUTPUT_DIR   = "/kaggle/working/safekube-deberta"
MAX_LEN      = 256
BATCH_SIZE   = 8
GRAD_ACCUM   = 2
EPOCHS       = 20
LR           = 2e-5   # standard DeBERTa fine-tune LR (5e-6 was too small)
SEED         = 42

torch.manual_seed(SEED)
np.random.seed(SEED)
device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
print(f"Device: {device}")

# ── Load Data ─────────────────────────────────────────────────────────────────
df = pd.read_csv(DATASET_PATH)
print(f"Total rows: {len(df)}")
print(f"Fault types: {df['fault_type'].nunique()}")
print(f"Splits: {df['split'].value_counts().to_dict()}")

# Encode labels
le = LabelEncoder()
df["label_id"] = le.fit_transform(df["fault_type"])
num_labels = len(le.classes_)
print(f"Number of classes: {num_labels}")
print(f"Classes: {list(le.classes_)}")

train_df = df[df["split"] == "train"].reset_index(drop=True)
test_df  = df[df["split"] == "test"].reset_index(drop=True)
print(f"\nTrain: {len(train_df)} | Test: {len(test_df)}")

# ── Class weights (handle imbalanced classes) ─────────────────────────────────
class_weights = compute_class_weight(
    class_weight="balanced",
    classes=np.arange(num_labels),
    y=train_df["label_id"].values,
)
class_weights_tensor = torch.tensor(class_weights, dtype=torch.float).to(device)
print(f"Class weight range: {class_weights.min():.3f} – {class_weights.max():.3f}")

# ── Tokenizer ─────────────────────────────────────────────────────────────────
tokenizer = AutoTokenizer.from_pretrained(MODEL_NAME)

# ── Dataset ───────────────────────────────────────────────────────────────────
class FaultDataset(Dataset):
    def __init__(self, df, tokenizer, max_len):
        self.texts  = df["text"].fillna("").tolist()
        self.labels = df["label_id"].tolist()
        self.tokenizer = tokenizer
        self.max_len   = max_len

    def __len__(self):
        return len(self.texts)

    def __getitem__(self, idx):
        enc = self.tokenizer(
            self.texts[idx],
            max_length=self.max_len,
            padding="max_length",
            truncation=True,
            return_tensors="pt",
        )
        return {
            "input_ids":      enc["input_ids"].squeeze(),
            "attention_mask": enc["attention_mask"].squeeze(),
            "labels":         torch.tensor(self.labels[idx], dtype=torch.long),
        }

train_dataset = FaultDataset(train_df, tokenizer, MAX_LEN)
test_dataset  = FaultDataset(test_df,  tokenizer, MAX_LEN)

# ── Model — with proper LayerNorm fix ─────────────────────────────────────────
print("\nLoading DeBERTa-v3-base with LayerNorm key remapping...")

# Step 1: build model architecture (random init)
config = AutoConfig.from_pretrained(MODEL_NAME, num_labels=num_labels)
model  = AutoModelForSequenceClassification.from_config(config)

# Step 2: load raw pretrained backbone weights from HuggingFace cache
#         Try safetensors first, fall back to pytorch_model.bin
try:
    ckpt_path = cached_file(MODEL_NAME, "model.safetensors")
    from safetensors.torch import load_file as load_safetensors
    raw_state = load_safetensors(ckpt_path)
    print("Loaded backbone from safetensors.")
except Exception:
    ckpt_path = cached_file(MODEL_NAME, "pytorch_model.bin")
    raw_state = torch.load(ckpt_path, map_location="cpu")
    print("Loaded backbone from pytorch_model.bin.")

# Step 3: remap gamma → weight, beta → bias in ALL keys
remapped = {}
for k, v in raw_state.items():
    new_k = re.sub(r"\.gamma$", ".weight", k)
    new_k = re.sub(r"\.beta$",  ".bias",   new_k)
    remapped[new_k] = v

# Step 4: load into model.deberta (backbone only; classifier head stays random)
missing, unexpected = model.deberta.load_state_dict(remapped, strict=False)
print(f"Backbone load  →  missing: {len(missing)}  unexpected: {len(unexpected)}")
if missing:
    print(f"  Sample missing   : {missing[:5]}")
if unexpected:
    print(f"  Sample unexpected: {unexpected[:5]}")

# Sanity-check: confirm LayerNorm weights are NOT all-ones (default init)
ln_weights = [
    p.data for n, p in model.named_parameters()
    if "layer_norm" in n.lower() and "weight" in n
]
if ln_weights:
    sample_mean = ln_weights[0].mean().item()
    print(f"LayerNorm[0] weight mean = {sample_mean:.4f}  "
          f"(should NOT be 1.0000 if fix worked)")

model.to(device)

# ── Weighted-loss Trainer ─────────────────────────────────────────────────────
class WeightedTrainer(Trainer):
    def compute_loss(self, model, inputs, return_outputs=False, **kwargs):
        labels = inputs.pop("labels")
        outputs = model(**inputs)
        logits  = outputs.logits
        loss = nn.CrossEntropyLoss(weight=class_weights_tensor)(logits, labels)
        return (loss, outputs) if return_outputs else loss

# ── Metrics ───────────────────────────────────────────────────────────────────
def compute_metrics(eval_pred):
    logits, labels = eval_pred
    preds  = np.argmax(logits, axis=-1)
    acc    = accuracy_score(labels, preds)
    f1w    = f1_score(labels, preds, average="weighted", zero_division=0)
    f1mac  = f1_score(labels, preds, average="macro",    zero_division=0)
    return {"accuracy": acc, "f1_weighted": f1w, "f1_macro": f1mac}

# ── Training Args ─────────────────────────────────────────────────────────────
training_args = TrainingArguments(
    output_dir                  = OUTPUT_DIR,
    num_train_epochs            = EPOCHS,
    per_device_train_batch_size = BATCH_SIZE,
    per_device_eval_batch_size  = BATCH_SIZE,
    gradient_accumulation_steps = GRAD_ACCUM,
    learning_rate               = LR,
    weight_decay                = 0.01,
    warmup_ratio                = 0.1,
    max_grad_norm               = 1.0,
    label_smoothing_factor      = 0.0,   # disabled — using class weights instead
    eval_strategy               = "epoch",
    save_strategy               = "epoch",
    save_total_limit            = 1,       # keep only best checkpoint → saves ~14 GB
    load_best_model_at_end      = True,
    metric_for_best_model       = "f1_weighted",
    greater_is_better           = True,
    logging_steps               = 10,
    fp16                        = False,
    bf16                        = False,
    seed                        = SEED,
    report_to                   = "none",
    dataloader_num_workers      = 2,
)

trainer = WeightedTrainer(
    model           = model,
    args            = training_args,
    train_dataset   = train_dataset,
    eval_dataset    = test_dataset,
    compute_metrics = compute_metrics,
    callbacks       = [EarlyStoppingCallback(early_stopping_patience=3)],
)

# ── Train ─────────────────────────────────────────────────────────────────────
print("\n" + "="*60)
print("TRAINING DeBERTa-v3-base")
print("="*60)
trainer.train()

# ── Evaluate ──────────────────────────────────────────────────────────────────
print("\n" + "="*60)
print("FINAL EVALUATION")
print("="*60)
results = trainer.evaluate()
print(f"\nAccuracy:    {results['eval_accuracy']:.4f} ({results['eval_accuracy']*100:.1f}%)")
print(f"F1 Weighted: {results['eval_f1_weighted']:.4f}")
print(f"F1 Macro:    {results['eval_f1_macro']:.4f}")

# Detailed per-class report
preds_output = trainer.predict(test_dataset)
preds = np.argmax(preds_output.predictions, axis=-1)
print("\n--- Per-Class Report ---")
print(classification_report(
    test_df["label_id"].tolist(),
    preds,
    target_names=le.classes_,
    zero_division=0,
))

# ── Save Model + Label Encoder ────────────────────────────────────────────────
os.makedirs(OUTPUT_DIR, exist_ok=True)
trainer.save_model(OUTPUT_DIR)
tokenizer.save_pretrained(OUTPUT_DIR)

label_map = {int(i): cls for i, cls in enumerate(le.classes_)}
with open(f"{OUTPUT_DIR}/label_map.json", "w") as f:
    json.dump(label_map, f, indent=2)

print(f"\nModel saved to {OUTPUT_DIR}")
print("Files:", os.listdir(OUTPUT_DIR))
