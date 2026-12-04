"""Shared two-head (L1 18 + L2 126) classifier for Gate 5/6.

Encoder: HuggingFace masked-LM checkpoint from the phase-4 model cache.
Checkpoints saved with heads.json (label orders) so batch inference can
reload without the taxonomy yaml.
"""

from __future__ import annotations

import os

import json
from dataclasses import dataclass
from pathlib import Path

import torch
import torch.nn as nn


@dataclass
class HeadConfig:
    encoder_dir: str
    l1_labels: list[str]
    l2_labels: list[str]
    max_len: int = 256


class TwoHeadClassifier(nn.Module):
    def __init__(self, encoder, hidden_size: int, n_l1: int, n_l2: int, dropout: float = 0.1):
        super().__init__()
        self.encoder = encoder
        self.dropout = nn.Dropout(dropout)
        self.l1_head = nn.Linear(hidden_size, n_l1)
        self.l2_head = nn.Linear(hidden_size, n_l2)

    def forward(self, input_ids, attention_mask, token_type_ids=None):
        hidden = self.encoder(input_ids=input_ids, attention_mask=attention_mask,
                              token_type_ids=token_type_ids).last_hidden_state
        pooled = self.dropout(hidden[:, 0])
        return self.l1_head(pooled), self.l2_head(pooled)


def load_encoder(encoder_dir: str):
    from transformers import AutoModel
    encoder = AutoModel.from_pretrained(encoder_dir, local_files_only=True)
    return encoder


def save_checkpoint(model: TwoHeadClassifier, tokenizer, config: HeadConfig, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    torch.save(model.state_dict(), out_dir / "heads.pt")
    encoder_dir = config.encoder_dir
    json_config = {
        "encoder_dir": encoder_dir,
        "l1_labels": config.l1_labels,
        "l2_labels": config.l2_labels,
        "max_len": config.max_len,
    }
    (out_dir / "heads.json").write_text(json.dumps(json_config, ensure_ascii=False), encoding="utf-8")
    tokenizer.save_pretrained(out_dir)


def load_checkpoint(model_dir: Path, device: str = "cuda"):
    from transformers import AutoTokenizer
    config = json.loads((model_dir / "heads.json").read_text(encoding="utf-8"))
    tokenizer = AutoTokenizer.from_pretrained(model_dir, local_files_only=True)
    encoder = load_encoder(config["encoder_dir"])
    hidden = encoder.config.hidden_size
    model = TwoHeadClassifier(encoder, hidden, len(config["l1_labels"]), len(config["l2_labels"]))
    state = torch.load(model_dir / "heads.pt", map_location="cpu")
    model.load_state_dict(state)
    model.to(device).eval()
    return model, tokenizer, config
