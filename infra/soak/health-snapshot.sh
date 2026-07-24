#!/bin/bash
set -u
TS=$(date -u +%Y-%m-%dT%H:%M:%SZ)
if HEALTH=$(curl -fsS http://192.168.50.110:8080/api/v1/health 2>/dev/null); then
  jq -c --arg ts "$TS" '. + {ts: $ts}' <<< "$HEALTH" >> /home/zhengmao/soak/health-log.jsonl
else
  printf '{"ts":"%s","source":"crypto-hourly","error":"dashboard_health_unavailable"}\n' "$TS" >> /home/zhengmao/soak/health-log.jsonl
fi
