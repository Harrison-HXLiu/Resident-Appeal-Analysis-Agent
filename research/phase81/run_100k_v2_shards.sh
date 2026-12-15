#!/bin/bash
set -u
source /root/rads_env.sh
export HF_HUB_OFFLINE=1
export PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True
OUT=/root/autodl-tmp/rads/outputs/phase81/full100k_v2_shards
CODE=/root/autodl-tmp/rads/code/phase81
ADAPTER=/root/autodl-tmp/rads/checkpoints/phase81/v2_expand_r16/latest
DATA=/root/autodl-tmp/rads/datasets/phase81/empirical_sample_100k_v1.parquet
mkdir -p "$OUT"
LOG="$OUT/run.log"
echo "CHAIN_START $(date '+%F %T')" >> "$LOG"
for i in 0 1 2 3 4 5 6 7 8 9; do
  tag=$(printf "%02d" "$i")
  s=$((i * 10000))
  j="$OUT/shard_${tag}.json"
  p="$OUT/shard_${tag}.parquet"
  if [ -s "$j" ] && [ -s "$p" ]; then
    echo "SKIP shard $tag exists $(date '+%F %T')" >> "$LOG"
    continue
  fi
  echo "BEGIN shard $tag offset $s $(date '+%F %T')" >> "$LOG"
  python "$CODE/bench_infer.py" --adapter-dir "$ADAPTER" --data "$DATA" --out "$j" --out-pred "$p" \
    --offset "$s" --limit 10000 --batch-size 32 --max-len 768 --max-new-tokens 80 --constrained \
    > "$OUT/shard_${tag}.log" 2>&1
  rc=$?
  echo "END shard $tag rc=$rc $(date '+%F %T')" >> "$LOG"
  if [ "$rc" -ne 0 ]; then
    echo "CHAIN_FAIL shard_$tag rc=$rc $(date '+%F %T')" >> "$LOG"
    exit "$rc"
  fi
done
python "$CODE/aggregate_100k_shards.py" >> "$LOG" 2>&1
echo "CHAIN_ALL_DONE $(date '+%F %T')" >> "$LOG"
