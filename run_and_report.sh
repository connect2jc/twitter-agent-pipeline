#!/bin/bash
# Twitter Engagement -- Run + Report (optional Discord/Convex integration)
set -euo pipefail

PIPELINE_DIR="$(cd "$(dirname "$0")" && pwd)"
LOG_FILE="$PIPELINE_DIR/logs/twitter-engage.log"

# Read optional config values
DISCORD_CHANNEL=$(python3 -c "import json; c=json.load(open('$PIPELINE_DIR/config.json')); print(c.get('discord_channel',''))" 2>/dev/null || echo "")
CONVEX_SYNC=$(python3 -c "import json; c=json.load(open('$PIPELINE_DIR/config.json')); print(c.get('convex_sync_script',''))" 2>/dev/null || echo "")

cd "$PIPELINE_DIR"
mkdir -p "$(dirname "$LOG_FILE")"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" >> "$LOG_FILE"; }

# --- Network pre-check with graduated backoff ---
wait_for_network() {
    local delays=(15 30 45 60 75)
    for i in "${!delays[@]}"; do
        if curl -sf --max-time 10 -o /dev/null https://x.com; then
            return 0
        fi
        local attempt=$((i + 1))
        log "Network check $attempt/5 failed, waiting ${delays[$i]}s..."
        sleep "${delays[$i]}"
    done
    return 1
}

if ! wait_for_network; then
    log "SKIPPED -- no network after 5 attempts (~3.5 min). Clean exit."
    exit 0
fi

NETWORK_UP=true

# --- Helper: check if error is network-related ---
is_network_error() {
    echo "$1" | grep -qiE 'connect|timeout|fetch|DNS|socket|SSL|ConnectionError|ConnectionReset|URLError|NewConnectionError'
}

# Report starting (optional Discord)
if [ -n "$DISCORD_CHANNEL" ]; then
    openclaw message send --channel discord --target "$DISCORD_CHANNEL" --message "Starting Twitter engage run..." 2>/dev/null || true
fi

# --- Run pipeline with transient-failure retry ---
run_pipeline() {
    python3 twitter_engage.py wakeup 2>&1
}

OUTPUT=$(run_pipeline) && PIPELINE_OK=true || { PIPELINE_OK=false; EXIT_CODE=$?; }

if [ "$PIPELINE_OK" = false ] && is_network_error "$OUTPUT"; then
    log "Pipeline failed with network error (exit $EXIT_CODE), retrying in 30s..."
    sleep 30
    OUTPUT=$(run_pipeline) && PIPELINE_OK=true || { PIPELINE_OK=false; EXIT_CODE=$?; }
    if [ "$PIPELINE_OK" = true ]; then
        log "Retry succeeded."
    else
        log "Retry also failed (exit $EXIT_CODE)."
    fi
fi

# --- Handle failure ---
if [ "$PIPELINE_OK" = false ]; then
    ERROR_MSG=$(echo "$OUTPUT" | tail -5 | tr '\n' ' ')
    log "FAILED (exit $EXIT_CODE): $ERROR_MSG"

    # Only report if network is up and integrations configured
    if curl -sf --max-time 5 -o /dev/null https://x.com 2>/dev/null; then
        if [ -n "$DISCORD_CHANNEL" ]; then
            openclaw message send --channel discord --target "$DISCORD_CHANNEL" --message "Twitter engage FAILED (exit $EXIT_CODE): $ERROR_MSG" 2>/dev/null || true
        fi
        if [ -n "$CONVEX_SYNC" ]; then
            "$CONVEX_SYNC" activity custom twitter "Run FAILED: $ERROR_MSG" 2>/dev/null || true
        fi
    else
        log "Network down -- skipping Discord/Convex failure report."
    fi
    exit "$EXIT_CODE"
fi

# Parse results from .last-run and .rate-state
LAST_RUN=$(cat "$PIPELINE_DIR/.last-run" 2>/dev/null || echo '{}')
RATE=$(cat "$PIPELINE_DIR/.rate-state" 2>/dev/null || echo '{}')

TYPE=$(echo "$LAST_RUN" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('type','unknown'))" 2>/dev/null || echo "unknown")
REPLIES=$(echo "$LAST_RUN" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('replies',0))" 2>/dev/null || echo "0")
LIKES=$(echo "$LAST_RUN" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('likes',0))" 2>/dev/null || echo "0")
RTS=$(echo "$LAST_RUN" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('retweets',0))" 2>/dev/null || echo "0")

DAY_REPLIES=$(echo "$RATE" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('replies',0))" 2>/dev/null || echo "0")
DAY_LIKES=$(echo "$RATE" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('likes',0))" 2>/dev/null || echo "0")
DAY_RTS=$(echo "$RATE" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('retweets',0))" 2>/dev/null || echo "0")

# Build summary
SUMMARY="Twitter engage completed ($TYPE)
This run: ${LIKES} likes, ${RTS} RTs, ${REPLIES} replies
Daily totals: ${DAY_LIKES}/20 likes, ${DAY_RTS}/5 RTs, ${DAY_REPLIES}/10 replies"

# Check for any issues in output
if echo "$OUTPUT" | grep -qi "error\|fail\|block\|rate.limit\|403\|429"; then
    SUMMARY="$SUMMARY
WARNING: Potential issues detected in output -- check logs"
fi

# Report to Discord (optional)
if [ -n "$DISCORD_CHANNEL" ]; then
    openclaw message send --channel discord --target "$DISCORD_CHANNEL" --message "$SUMMARY" 2>/dev/null || true
fi

# Sync to Convex (optional)
if [ -n "$CONVEX_SYNC" ]; then
    "$CONVEX_SYNC" activity custom twitter "Run ($TYPE): ${LIKES}L ${RTS}RT ${REPLIES}R | Day: ${DAY_LIKES}L/${DAY_RTS}RT/${DAY_REPLIES}R" 2>/dev/null || true
    "$CONVEX_SYNC" heartbeat twitter 2>/dev/null || true
fi

log "SUCCESS ($TYPE): ${LIKES}L ${RTS}RT ${REPLIES}R"
echo "$SUMMARY"
