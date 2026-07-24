#!/bin/bash
set -u
F=/home/zhengmao/soak/validation.jsonl
OUT=/home/zhengmao/soak/SOAK-VERDICT.txt
START_FILE=/home/zhengmao/soak/SOAK-START.txt
START=$(head -1 "$START_FILE" 2>/dev/null || echo NOT_STARTED)
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)
N=$(wc -l < "$F" 2>/dev/null || echo 0)
EXACT=$(grep -c '"verdict":"EXACT"' "$F" 2>/dev/null || true)
DRIFT=$(grep -c '"verdict":"DRIFT"' "$F" 2>/dev/null || true)
DIRTY=$(grep -c '"verdict":"VIEW_DIRTY"' "$F" 2>/dev/null || true)
STALE=$(grep -c '"verdict":"VIEW_STALE"' "$F" 2>/dev/null || true)
RACE=$(grep -c '"verdict":"RACE_INCONCLUSIVE"' "$F" 2>/dev/null || true)
UNAVAIL=$(grep -c '"verdict":"UNAVAILABLE"' "$F" 2>/dev/null || true)
TD=$(grep -oE '"non_resync_true_drift_count":[0-9]+' "$F" 2>/dev/null | tail -1 | grep -oE '[0-9]+$')
CH=$(systemctl is-active pm-marketdata@crypto-hourly 2>/dev/null || true)
TH=$(systemctl is-active pm-marketdata@daily-temperature 2>/dev/null || true)
VD=$(systemctl is-active pm-soak-validator 2>/dev/null || true)
DB=$(systemctl is-active pm-dashboard 2>/dev/null || true)
{
echo "SOAK VERDICT  (generated $NOW)"
echo "clean start:  $START"
echo "services:     crypto-hourly=$CH  daily-temperature=$TH  validator=$VD  dashboard=$DB"
echo "records:      $N"
echo "EXACT=${EXACT:-0}  VIEW_DIRTY=${DIRTY:-0}  VIEW_STALE=${STALE:-0}  RACE_INCONCLUSIVE=${RACE:-0}  UNAVAILABLE=${UNAVAIL:-0}"
echo "DRIFT=${DRIFT:-0}"
echo "non_resync_true_drift_count (latest summary): ${TD:-NA}"
if [ "$START" = NOT_STARTED ]; then
  echo "RESULT: STABILIZING (24h clock not started)"
elif [ "${DRIFT:-0}" -eq 0 ] && [ "${TD:-NA}" = 0 ]; then
  echo "RESULT: PASS-SO-FAR (raw DRIFT=0 and non-resync true drift=0)"
else
  echo "RESULT: REVIEW"
fi
} > "$OUT"
