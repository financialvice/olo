#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export CLOUDFLARE_ACCOUNT_ID="${CLOUDFLARE_ACCOUNT_ID:-$(bun -p 'process.env.CLOUDFLARE_ACCOUNT_ID ?? ""')}"
worker="${OLO_WORKER:-olo}"
if [[ $# == 0 ]]; then
  cf observability tail --worker "$worker"
else
  query=$(jq -cn --arg worker "$worker" --arg term "$1" '{
    queryId:"olo", dry:true, view:"events", limit:100,
    timeframe:{from:((now-86400)*1000|floor), to:(now*1000|floor)},
    parameters:{
      filters:[{key:"$metadata.service",type:"string",operation:"eq",value:$worker}],
      needle:{value:$term}
    }
  }')
  cf o11y telemetry query --body "$query" | jq -c '.events.events | reverse[]'
fi | jq --unbuffered -c 'select(.source.event != null) | {timestamp} + .source'
