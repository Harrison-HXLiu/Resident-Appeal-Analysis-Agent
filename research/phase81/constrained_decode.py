#!/usr/bin/env python3
"""Grammar-constrained decoding for Phase 8.1 Qwen3.5-9B structured label output.

Canonical grammar (identical to SFT training targets):
  主标签: <L1>|<L2>|<L2名称>；次标签: 无
  主标签: <L1>|<L2>|<L2名称>；次标签: <L2>|<名称>, <L2>|<名称>[, ... up to max_sec]
Only the 158 legal taxonomy labels are accepted; primary hierarchy is legal by construction.
"""
from __future__ import annotations

import argparse
import json


class TokenTrie:
    def __init__(self):
        self.children = [{}]
        self.terminal = [None]
        self.subtree = [set()]

    def insert(self, tokens, label):
        if not tokens:
            raise ValueError("empty token sequence")
        node = 0
        path = [0]
        for t in tokens:
            t = int(t)
            if t not in self.children[node]:
                self.children[node][t] = len(self.children)
                self.children.append({})
                self.terminal.append(None)
                self.subtree.append(set())
            node = self.children[node][t]
            path.append(node)
        if self.terminal[node] is not None:
            raise ValueError(f"duplicate trie terminal {self.terminal[node]} / {label}")
        self.terminal[node] = label
        for p in path:
            self.subtree[p].add(label)

    def allowed_children(self, node, predicate=None):
        out = {}
        for t, ch in self.children[node].items():
            if predicate is None or predicate(self.subtree[ch]):
                out[t] = ch
        return out


class State:
    __slots__ = ("mode", "fixed", "pos", "node", "primary", "seccount", "used")

    def __init__(self):
        self.mode = "fixed"
        self.fixed = "P0"
        self.pos = 0
        self.node = 0
        self.primary = None
        self.seccount = 0
        self.used = set()


class LabelGrammarLogitsProcessor:
    def __init__(self, taxonomy, tokenizer, eos_ids=None, max_sec=2):
        self.max_sec = max_sec
        self.tok = tokenizer
        self.eos_ids = {int(x) for x in (eos_ids or [tokenizer.eos_token_id])}
        self.l1 = taxonomy["l1"]
        self.l2 = taxonomy["l2"]
        self.l1_idx = {x["l1_id"]: i for i, x in enumerate(self.l1)}
        self.l2_idx = {x["l2_id"]: i for i, x in enumerate(self.l2)}
        # Boundary-aware tokenization: must match full-target tokenizer output used in SFT training.
        # Header/seps carry no trailing space; each label (and "无") is tokenized WITH its leading space.
        self.prefix = self._enc("主标签:")
        self.sep = self._enc("；次标签:")
        self.sep2 = self._enc(",")
        self.wu = self._enc(" 无")
        self.primary = TokenTrie()
        for i, x in enumerate(self.l2):
            self.primary.insert(self._enc(" " + f"{x['l1_id']}|{x['l2_id']}|{x['l2_name']}"), i)
        self.secondary = TokenTrie()
        for i, x in enumerate(self.l2):
            self.secondary.insert(self._enc(" " + f"{x['l2_id']}|{x['l2_name']}"), i)
        self.states = None
        self.vocab_size = None

    def _enc(self, s):
        ids = self.tok(s, add_special_tokens=False)["input_ids"]
        if not ids:
            raise ValueError(f"empty encoding for {s!r}")
        return [int(x) for x in ids]

    def _fixed_seq(self, name):
        return {"P0": self.prefix, "SEP": self.sep, "SEP2": self.sep2, "WU": self.wu}[name]

    def _sec_allowed(self, node, st: State):
        return self.secondary.allowed_children(
            node, lambda labels: any(l != st.primary and l not in st.used for l in labels))

    def allowed(self, st: State):
        if st.mode == "fixed":
            return {self._fixed_seq(st.fixed)[st.pos]}
        if st.mode == "primary":
            return set(self.primary.allowed_children(st.node).keys())
        if st.mode == "sec_decide":
            return set(self._sec_allowed(0, st).keys()) | {self.wu[0]}
        if st.mode == "sec_label":
            return set(self._sec_allowed(st.node, st).keys())
        if st.mode == "after_sec":
            out = set(self.eos_ids)
            if st.seccount < self.max_sec:
                out.add(self.sep2[0])
            return out
        if st.mode in ("after_none", "done"):
            return set(self.eos_ids)
        raise RuntimeError(f"bad mode {st.mode}")

    def advance(self, st: State, token: int):
        token = int(token)
        if st.mode == "done":
            return st
        if st.mode == "fixed":
            seq = self._fixed_seq(st.fixed)
            if token != seq[st.pos]:
                raise RuntimeError(f"illegal fixed token {token} expected {seq[st.pos]} at {st.fixed}[{st.pos}]")
            st.pos += 1
            if st.pos == len(seq):
                if st.fixed == "P0":
                    st.mode, st.node = "primary", 0
                elif st.fixed == "SEP":
                    st.mode = "sec_decide"
                elif st.fixed == "SEP2":
                    st.mode, st.node = "sec_label", 0
                elif st.fixed == "WU":
                    st.mode = "after_none"
                st.fixed, st.pos = "", 0
            return st
        if st.mode == "primary":
            ch = self.primary.children[st.node]
            if token not in ch:
                raise RuntimeError(f"illegal primary token {token} at node {st.node}")
            st.node = ch[token]
            lab = self.primary.terminal[st.node]
            if lab is not None:
                st.primary = lab
                st.mode, st.fixed, st.pos = "fixed", "SEP", 0
            return st
        if st.mode == "sec_decide":
            if token == self.wu[0]:
                if len(self.wu) == 1:
                    st.mode = "after_none"
                else:
                    st.mode, st.fixed, st.pos = "fixed", "WU", 1
                return st
            allowed = self._sec_allowed(0, st)
            if token not in allowed:
                raise RuntimeError(f"illegal sec_decide token {token}")
            st.mode, st.node = "sec_label", allowed[token]
            return self._maybe_sec_terminal(st)
        if st.mode == "sec_label":
            ch = self._sec_allowed(st.node, st)
            if token not in ch:
                raise RuntimeError(f"illegal secondary token {token} at node {st.node}")
            st.node = ch[token]
            return self._maybe_sec_terminal(st)
        if st.mode == "after_sec":
            if token in self.eos_ids:
                st.mode = "done"
                return st
            if token == self.sep2[0] and st.seccount < self.max_sec:
                if len(self.sep2) == 1:
                    st.mode, st.node = "sec_label", 0
                else:
                    st.mode, st.fixed, st.pos = "fixed", "SEP2", 1
                return st
            raise RuntimeError(f"illegal after_sec token {token}")
        if st.mode == "after_none":
            if token in self.eos_ids:
                st.mode = "done"
                return st
            raise RuntimeError(f"illegal after_none token {token}")
        raise RuntimeError(f"bad mode {st.mode}")

    def _maybe_sec_terminal(self, st: State):
        lab = self.secondary.terminal[st.node]
        if lab is not None:
            if lab == st.primary or lab in st.used:
                raise RuntimeError("secondary duplicates primary/used")
            st.used.add(lab)
            st.seccount += 1
            st.mode = "after_sec"
        return st

    def __call__(self, input_ids, scores):
        import torch
        B = input_ids.shape[0]
        if self.states is None:
            self.states = [State() for _ in range(B)]
        else:
            prev = input_ids[:, -1].tolist()
            for i in range(B):
                self.states[i] = self.advance(self.states[i], prev[i])
        self.vocab_size = scores.shape[-1]
        for i, st in enumerate(self.states):
            allow = self.allowed(st) or set(self.eos_ids)
            mask = torch.zeros(self.vocab_size, dtype=torch.bool, device=scores.device)
            for t in allow:
                if 0 <= t < self.vocab_size:
                    mask[t] = True
            scores[i, ~mask] = torch.finfo(scores.dtype).min
        return scores


def canonical_text(tax, primary_idx, sec_indices):
    l2 = tax["l2"]
    p = l2[primary_idx]
    sec = "无" if not sec_indices else ", ".join(f"{l2[i]['l2_id']}|{l2[i]['l2_name']}" for i in sec_indices)
    return f"主标签: {p['l1_id']}|{p['l2_id']}|{p['l2_name']}；次标签: {sec}"


def grammar_walk(proc, tax, primary_idx, sec_indices, eos):
    """Build the canonical token sequence by walking the grammar state machine."""
    st = State()
    toks = []
    l2 = tax["l2"]
    p_toks = proc._enc(" " + f"{l2[primary_idx]['l1_id']}|{l2[primary_idx]['l2_id']}|{l2[primary_idx]['l2_name']}")
    p_pos = 0
    sec_toks = [proc._enc(" " + f"{l2[i]['l2_id']}|{l2[i]['l2_name']}") for i in sec_indices]
    sec_cur = 0
    sec_pos = 0
    for _ in range(500):
        if st.mode == "done":
            break
        if st.mode == "fixed":
            tok = proc._fixed_seq(st.fixed)[st.pos]
        elif st.mode == "primary":
            tok = p_toks[p_pos]; p_pos += 1
        elif st.mode == "sec_decide":
            if not sec_toks:
                tok = proc.wu[0]
            else:
                # pick a token allowed at root that matches our next target label path
                tok = sec_toks[0][0]
        elif st.mode == "sec_label":
            if st.node == 0:
                sec_pos = 0
            tok = sec_toks[sec_cur][sec_pos]; sec_pos += 1
        elif st.mode == "after_sec":
            if sec_cur + 1 < len(sec_toks):
                tok = proc.sep2[0]
                if len(proc.sep2) == 1:
                    pass
            else:
                tok = eos
            if tok == proc.sep2[0]:
                pass
        elif st.mode == "after_none":
            tok = eos
        else:
            raise RuntimeError(st.mode)
        if st.mode == "after_sec" and tok == proc.sep2[0]:
            # after sep2 (and any trailing sep2 tokens via fixed state) we enter next secondary root
            if len(proc.sep2) == 1:
                # advance will consume sep2 token and enter sec_label root because mode was after_sec
                pass
            # increment sec_cur when leaving after_sec via sep2; fixed SEP2 path handled after consuming whole seq
        before_mode = st.mode
        before_fixed = st.fixed
        st = proc.advance(st, tok)
        toks.append(tok)
        if before_mode == "sec_decide" and sec_toks and st.mode == "sec_label":
            sec_pos = 1
        if before_mode == "after_sec" and tok == proc.sep2[0]:
            sec_cur += 1
        elif before_mode == "fixed" and before_fixed == "SEP2" and st.mode == "sec_label" and st.node == 0:
            pass
        if st.mode == "done":
            break
    return st, toks


def self_test(proc, tax, eos, n=158):
    l2 = tax["l2"]
    ok = 0
    exact_tokens = 0
    fails = []
    for pi in range(len(l2)):
        for secs in ([], [i for i in [(pi + 1) % len(l2), (pi + 7) % len(l2)]]):
            st, toks = grammar_walk(proc, tax, pi, secs, eos)
            text = proc.tok.decode(toks, skip_special_tokens=True)
            exp = canonical_text(tax, pi, secs)
            exp_ids = proc.tok(exp, add_special_tokens=False)["input_ids"] + [eos]
            if st.mode == "done" and text == exp:
                ok += 1
                if toks == exp_ids:
                    exact_tokens += 1
                elif len(fails) < 3:
                    fails.append({"kind": "token_diff", "pi": pi, "secs": secs, "walk": toks[:16], "expected": exp_ids[:16]})
            else:
                fails.append({"kind": "walk", "pi": pi, "secs": secs, "mode": st.mode, "text": text[:80], "exp": exp[:80]})
                if len(fails) >= 5:
                    break
        if len(fails) >= 5:
            break
    # negative checks: illegal label/duplicate should be rejected
    neg = 0
    st = State()
    for t in proc.prefix:
        st = proc.advance(st, t)
    # pick a token not in primary root children
    illegal = next(i for i in range(min(1000, len(proc.tok))) if i not in proc.primary.children[0] and i not in proc.eos_ids)
    try:
        proc.advance(State(mode="primary", node=0) if False else st, illegal)
    except RuntimeError:
        neg += 1
    print(json.dumps({"walks_ok": ok, "expected": len(l2) * 2, "exact_full_token_match": exact_tokens, "fails": fails[:2],
                      "negative_illegal_rejected": neg, "prefix": proc.prefix, "sep": proc.sep, "sep2": proc.sep2, "wu": proc.wu, "eos": eos}, ensure_ascii=False, indent=2))
    return ok == len(l2) * 2 and neg == 1 and exact_tokens == len(l2) * 2


if __name__ == "__main__":
    from transformers import AutoTokenizer
    ap = argparse.ArgumentParser()
    ap.add_argument("--model-dir", default="/root/autodl-tmp/rads/models/Qwen3.5-9B")
    ap.add_argument("--taxonomy", default="/root/autodl-tmp/rads/datasets/phase81/taxonomy/TAXONOMY_V01.json")
    args = ap.parse_args()
    tax = json.load(open(args.taxonomy, encoding="utf-8"))
    tok = AutoTokenizer.from_pretrained(args.model_dir, local_files_only=True)
    proc = LabelGrammarLogitsProcessor(tax, tok, eos_ids=[tok.eos_token_id], max_sec=2)
    ok = self_test(proc, tax, tok.eos_token_id)
    print("SELF_TEST", "PASS" if ok else "FAIL")
