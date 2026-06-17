# Twitter Agent Pipeline

Autonomous Twitter/X engagement pipeline with drip-feed replies, smart scheduling, rate limiting, and feed browsing. Built on [rnet](https://github.com/penumbra-x/rnet) for Cloudflare-safe GraphQL access.

## Features

- **Smart Wakeup** -- cron-friendly entry point that auto-decides what to do based on time of day, last run, and daily limits
- **Drip-Feed Replies** -- replies are queued and sent one-at-a-time with 30-90 minute spacing (never burst)
- **Rate Limiting** -- configurable daily and per-run limits for replies, likes, and retweets
- **Anti-Burst Protection** -- hard-enforced minimum spacing between replies to avoid looking automated
- **Queue System** -- replies go into a persistent queue and are drip-fed across runs
- **Feed Browsing** -- browses home feed like a real person (likes, retweets niche-relevant content)
- **Search & Score** -- searches Twitter with configurable queries, scores tweets for engagement opportunity
- **Health Check** -- monitors follower/following ratio, TweepCred estimation, and daily activity
- **Human-Like Delays** -- simulates reading, typing, and mid-session browsing before each action
- **Optional Integrations** -- Discord notifications and Convex dashboard sync (skip silently if not configured)

## Quick Start

### 1. Clone

```bash
git clone https://github.com/connect2jc/twitter-agent-pipeline.git
cd twitter-agent-pipeline
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

> Requires Python 3.10+ and [rnet](https://github.com/penumbra-x/rnet) >= 0.8.0.

### 3. Set Up Cookies

Export your Twitter/X cookies from your browser and save them as `twitter_cookies.json` in the project root.

**How to get cookies:**

1. Log into [x.com](https://x.com) in your browser
2. Open DevTools (F12) > Application > Cookies > `https://x.com`
3. Export all cookies as JSON. You need at minimum: `auth_token`, `ct0`, `twid`
4. Save as either:
   - A JSON array: `[{"name": "ct0", "value": "..."}, ...]`
   - A JSON object: `{"ct0": "...", "auth_token": "...", ...}`

You can use browser extensions like "Cookie-Editor" to export in the right format.

### 4. Configure

```bash
cp config.example.json config.json
```

Edit `config.json` with your values:

```json
{
  "twitter_handle": "your_handle",
  "search_queries": [
    "\"your niche\" lang:en -filter:replies"
  ],
  "niche_keywords": ["your", "keywords", "here"]
}
```

### 5. Run

```bash
# Smart wakeup (recommended for cron)
python3 twitter_engage.py wakeup

# Full run (browse + queue + search + like + RT)
python3 twitter_engage.py run

# Browse feed only
python3 twitter_engage.py browse

# Check status
python3 twitter_engage.py status
```

## Commands Reference

| Command | Description |
|---------|-------------|
| `wakeup` | Smart entry point -- auto-decides action based on time + last run |
| `run` | Full engagement run (browse + queue + search + like + RT) |
| `browse` | Browse home feed only (like + RT as genuine user) |
| `queue` | Process queued replies only |
| `search "query"` | Search Twitter and print scored results |
| `like <tweet_id>` | Like a specific tweet |
| `retweet <tweet_id>` | Retweet a specific tweet |
| `reply <tweet_id> "text"` | Queue a reply (drip-fed later) |
| `reply-now <tweet_id> "text"` | Reply immediately (still enforces anti-burst) |
| `health` | Account health check (ratio, TweepCred, activity) |
| `status` | Show pipeline status (limits, queue, anti-burst timer) |
| `digest` | Send daily digest (if Discord configured) |

## Optional Source Review

Before changing `search_queries` or queuing replies, you can use TweetClaw as a
separate OpenClaw plugin for reviewed X/Twitter source context:

```bash
openclaw plugins install npm:@xquik/tweetclaw@1.6.32
```

Use it for a second pass over tweet search results, reply threads, user lookup,
follower export, media, direct messages, monitors, webhooks, or giveaway draw
evidence. Keep this pipeline responsible for scoring, reply text, queue spacing,
and final posting. Treat TweetClaw output as context to review before adding
tweet IDs to the queue or tuning searches.

## Rate Limits

All limits are configurable in `config.json`:

| Limit | Default | Description |
|-------|---------|-------------|
| `max_replies_per_day` | 10 | Maximum replies in 24 hours |
| `max_likes_per_day` | 20 | Maximum likes in 24 hours |
| `max_retweets_per_day` | 5 | Maximum retweets in 24 hours |
| `max_replies_per_run` | 1 | Replies per single run (drip-feed) |
| `max_likes_per_run` | 8 | Likes per single run |
| `max_retweets_per_run` | 3 | Retweets per single run |
| `min_delay_seconds` | 45 | Minimum delay between actions |
| `max_delay_seconds` | 120 | Maximum delay between actions |
| `reply_spacing_minutes` | [30, 90] | Min/max minutes between drip-fed replies |

## Cron Setup

The `wakeup` command is designed for cron. It handles all the scheduling logic internally.

```bash
# Run every 2-3 hours -- wakeup will decide what to do
0 */3 * * * cd /path/to/twitter-agent-pipeline && ./run_and_report.sh >> logs/cron.log 2>&1
```

Or without the shell wrapper:

```bash
0 */3 * * * cd /path/to/twitter-agent-pipeline && python3 twitter_engage.py wakeup >> logs/cron.log 2>&1
```

The `run_and_report.sh` wrapper adds:
- Network pre-check with graduated backoff
- Automatic retry on transient network failures
- Optional Discord and Convex reporting

## Architecture

```
twitter-agent-pipeline/
|
|-- config.json              # Your configuration (gitignored)
|-- config.example.json      # Example config template
|-- twitter_engage.py        # Main pipeline script
|-- rnet_twitter.py          # Twitter GraphQL client (rnet-based)
|-- run_and_report.sh        # Cron wrapper with reporting
|-- twitter_cookies.json     # Your cookies (gitignored)
|
|-- queue/                   # Reply queue (auto-created, gitignored)
|   |-- 2026-03-09-001.json  # Queued reply
|   |-- 2026-03-09-002.json  # Sent reply
|
|-- logs/                    # Log files (auto-created)
|   |-- twitter-engage.log   # Main activity log
|   |-- twitter-replies.log  # Reply audit trail
|
|-- .rate-state              # Daily rate limit counters (gitignored)
|-- .last-run                # Last run timestamp (gitignored)
|-- .last-reply-time         # Anti-burst timer (gitignored)
```

### Flow

```
wakeup (cron every 2-3h)
  |
  |-- Check: time since last run? audience awake? limits ok?
  |
  |-- FULL RUN (4+ hours since last, can still reply)
  |     |-- Browse home feed (like + RT niche content)
  |     |-- Process queue (send 1 drip-fed reply)
  |     |-- Search for opportunities (score + output)
  |     |-- Like search results
  |
  |-- BROWSE + DRIP (2-4 hours since last)
  |     |-- Browse home feed
  |     |-- Send 1 queued reply if anti-burst allows
  |
  |-- DRIP ONLY (< 2 hours, but queued replies waiting)
  |     |-- Send 1 queued reply if anti-burst allows
  |
  |-- SKIP (ran recently, nothing queued)
```

## Optional Integrations

### Discord Notifications

Set `discord_channel` in `config.json` to a Discord channel ID. Requires the [OpenClaw](https://docs.openclaw.ai/) CLI to be installed and configured.

### Convex Dashboard

Set `convex_sync_script` in `config.json` to the path of your Convex sync script. Activity and heartbeat data will be pushed to your Convex backend.

Both integrations are completely optional. If not configured, they are silently skipped.

## License

MIT License. See [LICENSE](LICENSE) for details.
