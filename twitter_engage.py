#!/usr/bin/env python3
"""Twitter Engagement Pipeline — Automated search, reply, like, retweet, browse via rnet GraphQL.

Usage:
    python3 twitter_engage.py wakeup            — SMART: auto-decides what to do based on time + last run
    python3 twitter_engage.py run               — Full run (browse feed + queue + search + like + RT)
    python3 twitter_engage.py browse             — Browse home feed only (like + RT as genuine user)
    python3 twitter_engage.py queue              — Process queued replies only
    python3 twitter_engage.py search "query"     — Search and print results
    python3 twitter_engage.py like <tweet_id>    — Like a tweet
    python3 twitter_engage.py retweet <tweet_id> — Retweet a tweet
    python3 twitter_engage.py reply <tweet_id> "text" — Reply to a tweet
    python3 twitter_engage.py health             — Account health check
    python3 twitter_engage.py status             — Show pipeline status

The `wakeup` command is designed for cron jobs on machines that aren't always online.
It checks the current UTC hour, time since last run, and daily limits to decide:
  - Full run (search + reply + browse) when audience is awake and it's been 4+ hours
  - Browse only (likes + RTs) when audience is awake but ran recently
  - Browse once when audience is asleep (build genuine activity)
  - Skip if ran < 2 hours ago or daily limits reached
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

# Add script dir to path for rnet_twitter import
SCRIPT_DIR = Path(__file__).parent
sys.path.insert(0, str(SCRIPT_DIR))

# Load config
CONFIG = json.loads((SCRIPT_DIR / "config.json").read_text())

from rnet_twitter import RnetTwitterClient, TwitterAPIError

# -- Config (from config.json) ---------------------------------------------

COOKIES_FILE = SCRIPT_DIR / CONFIG.get("cookies_file", "twitter_cookies.json")
QUEUE_DIR = SCRIPT_DIR / "queue"
RATE_FILE = SCRIPT_DIR / ".rate-state"
LOG_DIR = SCRIPT_DIR / "logs"
ENGAGE_LOG = LOG_DIR / "twitter-engage.log"
REPLY_LOG = LOG_DIR / "twitter-replies.log"

MY_HANDLE = CONFIG["twitter_handle"]
LAST_RUN_FILE = SCRIPT_DIR / ".last-run"

# Audience hours (in UTC). Active engagement happens during these hours.
AUDIENCE_HOURS_UTC = CONFIG.get("audience_hours_utc", list(range(14, 24)) + list(range(0, 4)))

# Safety limits from config
_limits = CONFIG.get("limits", {})
MAX_REPLIES_PER_DAY = _limits.get("max_replies_per_day", 10)
MAX_LIKES_PER_DAY = _limits.get("max_likes_per_day", 20)
MAX_RETWEETS_PER_DAY = _limits.get("max_retweets_per_day", 5)
MAX_REPLIES_PER_RUN = _limits.get("max_replies_per_run", 1)
MAX_LIKES_PER_RUN = _limits.get("max_likes_per_run", 8)
MAX_RETWEETS_PER_RUN = _limits.get("max_retweets_per_run", 3)
MIN_DELAY_SECONDS = _limits.get("min_delay_seconds", 45)
MAX_DELAY_SECONDS = _limits.get("max_delay_seconds", 120)
REPLY_SPACING_MINUTES = tuple(_limits.get("reply_spacing_minutes", [30, 90]))

# Search queries — rotated each run (3 picked randomly per run)
SEARCH_QUERIES = CONFIG.get("search_queries", [])

# Skip these accounts (competitors, bots, huge accounts)
SKIP_AUTHORS = set(a.lower() for a in CONFIG.get("skip_authors", []))
SKIP_AUTHORS.add(MY_HANDLE.lower())

# Niche keywords for feed retweet filtering
NICHE_KEYWORDS = CONFIG.get("niche_keywords", [])

# -- Logging ----------------------------------------------------------------

def log(msg: str, file: Path = ENGAGE_LOG) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}\n"
    with open(file, "a") as f:
        f.write(line)
    print(line.strip())


def log_reply(tweet_id: str, reply_id: str, author: str, text: str) -> None:
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] REPLY to @{author} ({tweet_id}) | reply_id={reply_id} | {text[:120]}\n"
    with open(REPLY_LOG, "a") as f:
        f.write(line)

# -- Reporting (optional integrations) -------------------------------------

CONVEX_SYNC = CONFIG.get("convex_sync_script", "")
DISCORD_CHANNEL = CONFIG.get("discord_channel", "")
DAILY_REPORT_FILE = SCRIPT_DIR / ".daily-report.json"

def sync_to_convex(action: str, details: str) -> None:
    """Post activity to Convex dashboard (skipped if not configured)."""
    if not CONVEX_SYNC:
        return
    try:
        import subprocess
        escaped = details.replace('"', '\\"').replace('\n', ' ')
        subprocess.run(
            [CONVEX_SYNC, "activity", "custom", "twitter", escaped],
            capture_output=True, timeout=15,
        )
        subprocess.run(
            [CONVEX_SYNC, "heartbeat", "twitter"],
            capture_output=True, timeout=10,
        )
    except Exception:
        pass  # Non-critical, don't break the pipeline


def send_discord(message: str) -> None:
    """Send a message to Discord (skipped if not configured)."""
    if not DISCORD_CHANNEL:
        return
    try:
        import subprocess
        subprocess.run(
            ["openclaw", "message", "send", "--channel", "discord",
             "--target", DISCORD_CHANNEL,
             "--message", message],
            capture_output=True, timeout=15,
        )
    except Exception:
        pass


def update_daily_report(rate: "RateState", run_type: str, extra: dict | None = None) -> None:
    """Accumulate daily stats for the end-of-day digest."""
    report = {}
    if DAILY_REPORT_FILE.exists():
        try:
            report = json.loads(DAILY_REPORT_FILE.read_text())
            if report.get("date") != rate.date:
                report = {}
        except Exception:
            report = {}

    runs = report.get("runs", [])
    runs.append({
        "time": datetime.now().strftime("%H:%M"),
        "type": run_type,
        **(extra or {}),
    })

    report.update({
        "date": rate.date,
        "total_replies": rate.replies,
        "total_likes": rate.likes,
        "total_retweets": rate.retweets,
        "total_feed_reads": rate.feed_reads,
        "runs": runs,
    })
    DAILY_REPORT_FILE.write_text(json.dumps(report, indent=2))


def send_daily_digest() -> None:
    """Send daily digest via Discord (if configured)."""
    if not DAILY_REPORT_FILE.exists():
        return

    try:
        report = json.loads(DAILY_REPORT_FILE.read_text())
    except Exception:
        return

    if report.get("date") != datetime.now().strftime("%Y-%m-%d"):
        return

    runs = report.get("runs", [])
    if not runs:
        return

    subject = f"Twitter Pipeline -- {report['date']} Daily Digest"
    body = f"""Twitter Engagement Report -- {report['date']}
{'='*50}

Activity Summary:
  Replies sent:    {report.get('total_replies', 0)}/{MAX_REPLIES_PER_DAY}
  Tweets liked:    {report.get('total_likes', 0)}/{MAX_LIKES_PER_DAY}
  Retweets:        {report.get('total_retweets', 0)}/{MAX_RETWEETS_PER_DAY}
  Feed reads:      {report.get('total_feed_reads', 0)}
  Total runs:      {len(runs)}

Run Details:
"""
    for r in runs:
        body += f"  [{r.get('time', '?')}] {r.get('type', '?')}"
        if r.get("opportunities"):
            body += f" -- {r['opportunities']} opportunities found"
        if r.get("replies_sent"):
            body += f", {r['replies_sent']} replies sent"
        body += "\n"

    body += f"\nAccount: @{MY_HANDLE}\n"

    send_discord(f"{subject}\n\n{body}")
    log(f"Daily digest sent for {report['date']}")


# -- Rate Limiting ----------------------------------------------------------

class RateState:
    def __init__(self):
        self.date = datetime.now().strftime("%Y-%m-%d")
        self.replies = 0
        self.likes = 0
        self.retweets = 0
        self.feed_reads = 0
        self._load()

    def _load(self):
        if RATE_FILE.exists():
            try:
                data = json.loads(RATE_FILE.read_text())
                if data.get("date") == self.date:
                    self.replies = data.get("replies", 0)
                    self.likes = data.get("likes", 0)
                    self.retweets = data.get("retweets", 0)
                    self.feed_reads = data.get("feed_reads", 0)
            except (json.JSONDecodeError, KeyError):
                pass

    def save(self):
        RATE_FILE.write_text(json.dumps({
            "date": self.date,
            "replies": self.replies,
            "likes": self.likes,
            "retweets": self.retweets,
            "feed_reads": self.feed_reads,
        }))

    def can_reply(self) -> bool:
        return self.replies < MAX_REPLIES_PER_DAY

    def can_like(self) -> bool:
        return self.likes < MAX_LIKES_PER_DAY

    def can_retweet(self) -> bool:
        return self.retweets < MAX_RETWEETS_PER_DAY

    def add_reply(self):
        self.replies += 1
        self.save()

    def add_like(self):
        self.likes += 1
        self.save()

    def add_retweet(self):
        self.retweets += 1
        self.save()

    def add_feed_read(self):
        self.feed_reads += 1
        self.save()


# -- Human-like Delay ------------------------------------------------------

async def human_delay(action: str = "next action"):
    delay = random.randint(MIN_DELAY_SECONDS, MAX_DELAY_SECONDS)
    log(f"Waiting {delay}s before {action} (human pace)")
    await asyncio.sleep(delay)


# -- Anti-Burst Protection -------------------------------------------------

LAST_REPLY_FILE = SCRIPT_DIR / ".last-reply-time"

def get_minutes_since_last_reply() -> float:
    """Check how many minutes since the last reply was sent."""
    if LAST_REPLY_FILE.exists():
        try:
            ts = LAST_REPLY_FILE.read_text().strip()
            last = datetime.fromisoformat(ts)
            return (datetime.now() - last).total_seconds() / 60
        except Exception:
            pass
    return 999  # Never replied today

def record_reply_sent():
    """Record that a reply was just sent. Used for drip-feed spacing."""
    LAST_REPLY_FILE.write_text(datetime.now().isoformat())

def can_send_reply_now() -> bool:
    """HARD RULE: Must wait at least REPLY_SPACING_MINUTES[0] between replies.
    This is the core anti-burst protection. No bypass. No override.
    """
    mins = get_minutes_since_last_reply()
    min_spacing = REPLY_SPACING_MINUTES[0]
    if mins < min_spacing:
        log(f"ANTI-BURST: Last reply was {mins:.0f}m ago, need {min_spacing}m. Blocked.")
        return False
    return True


# -- Tweet Filtering -------------------------------------------------------

def is_good_target(tweet: dict) -> bool:
    """Filter tweets for engagement quality."""
    author = tweet.get("author", "").lower()

    # Skip self, known bots, competitors
    if author in SKIP_AUTHORS:
        return False

    # Skip replies (we want original tweets)
    if tweet.get("is_reply"):
        return False

    # Skip tweets with too many replies already (we won't be seen)
    if tweet.get("reply_count", 0) > 50:
        return False

    # Skip very low engagement (likely bot)
    views = tweet.get("views", 0)
    if views < 5:
        return False

    # Skip tweets older than 48 hours
    created = tweet.get("created_at", "")
    if created:
        try:
            from email.utils import parsedate_to_datetime
            tweet_time = parsedate_to_datetime(created)
            if datetime.now(tweet_time.tzinfo) - tweet_time > timedelta(hours=48):
                return False
        except Exception:
            pass

    # Skip very short tweets (likely not substantive)
    text = tweet.get("text", "")
    if len(text) < 30:
        return False

    return True


def score_tweet(tweet: dict) -> float:
    """Score a tweet for engagement opportunity. Higher = better."""
    score = 0.0

    # Sweet spot: some engagement but few replies (we'll be noticed)
    likes = tweet.get("favorite_count", 0)
    replies = tweet.get("reply_count", 0)
    views = tweet.get("views", 0)

    # Likes indicate quality content
    if likes >= 5:
        score += 2
    if likes >= 20:
        score += 3
    if likes >= 50:
        score += 5

    # Few replies = our reply will be seen
    if replies == 0:
        score += 5
    elif replies < 5:
        score += 3
    elif replies < 10:
        score += 1

    # Good view count means the tweet is getting distributed
    if views >= 100:
        score += 1
    if views >= 500:
        score += 2
    if views >= 1000:
        score += 3

    # Engagement ratio (high likes per reply = good opportunity)
    if replies > 0:
        ratio = likes / replies
        if ratio > 5:
            score += 3

    return score


# -- Queue Processing ------------------------------------------------------

def queue_reply(tweet_id: str, author: str, text: str, tweet_url: str = "") -> Path:
    """Add a reply to the queue. It will be drip-fed by process_queue().

    Replies are NEVER sent immediately. They go into the queue and get
    sent one-at-a-time with 30-90 minute spacing between them.
    """
    QUEUE_DIR.mkdir(parents=True, exist_ok=True)

    today = datetime.now().strftime("%Y-%m-%d")
    existing = sorted(QUEUE_DIR.glob(f"{today}-*.json"))
    seq = len(existing) + 1
    filepath = QUEUE_DIR / f"{today}-{seq:03d}.json"

    data = {
        "status": "queued",
        "created_at": datetime.now().isoformat(),
        "target_tweet_id": tweet_id,
        "target_tweet_url": tweet_url or f"https://x.com/i/status/{tweet_id}",
        "target_user": author,
        "reply_text": text,
    }
    filepath.write_text(json.dumps(data, indent=2))
    log(f"Queued reply to @{author} ({tweet_id}) -- will drip-feed later")
    return filepath


async def process_queue(client: RnetTwitterClient, rate: RateState) -> int:
    """Process queued replies -- DRIP-FEED: max 1 reply per call.

    HARD RULES (enforced in code, cannot be bypassed):
    1. Only 1 reply per run (MAX_REPLIES_PER_RUN = 1)
    2. Must wait 30-90 minutes since last reply (anti-burst)
    3. Simulates reading the tweet before replying (5-15s)
    4. 50% chance of doing a random like mid-session (natural behavior)
    5. Simulates typing time proportional to reply length

    The cron fires every 3 hours. Each run sends at most 1 queued reply.
    5 replies = spread across ~4-8 hours, mixed with browsing and likes.
    """
    QUEUE_DIR.mkdir(parents=True, exist_ok=True)
    sent = 0

    # HARD RULE: Check anti-burst timer
    if not can_send_reply_now():
        mins = get_minutes_since_last_reply()
        log(f"Queue: anti-burst active ({mins:.0f}m since last reply, need {REPLY_SPACING_MINUTES[0]}m)")
        return 0

    queue_files = sorted(QUEUE_DIR.glob("*.json"))
    for qf in queue_files:
        if not rate.can_reply():
            log("Rate limit reached, stopping queue processing")
            break

        if sent >= MAX_REPLIES_PER_RUN:
            remaining = sum(1 for f in queue_files if json.loads(f.read_text()).get("status") == "queued")
            if remaining > 0:
                log(f"Drip-feed: {remaining} more replies queued for later runs")
            break

        try:
            data = json.loads(qf.read_text())
        except (json.JSONDecodeError, KeyError):
            continue

        if data.get("status") != "queued":
            continue

        tweet_id = data.get("target_tweet_id", "")
        if not tweet_id:
            tweet_url = data.get("target_tweet_url", "")
            tweet_id = tweet_url.rstrip("/").split("/")[-1] if tweet_url else ""

        reply_text = data.get("reply_text", "")
        target_user = data.get("target_user", "")

        if not tweet_id or not reply_text:
            log(f"Skipping {qf.name}: missing tweet_id or reply_text")
            continue

        # -- Simulate human behavior before replying --

        # 1. "Read" the tweet (5-15 seconds)
        read_time = random.randint(5, 15)
        log(f"Reading @{target_user}'s tweet... ({read_time}s)")
        await asyncio.sleep(read_time)

        # 2. Maybe browse/like something mid-session (50% chance)
        if random.random() > 0.5 and rate.can_like():
            try:
                feed = await client.get_home_latest(count=10)
                if feed:
                    pick = random.choice([t for t in feed
                                          if t.get("author", "").lower() != MY_HANDLE.lower()][:5])
                    await client.favorite_tweet(pick["id"])
                    rate.add_like()
                    log(f"Mid-session like: @{pick['author']} (natural break)")
                    await asyncio.sleep(random.randint(8, 25))
            except (TwitterAPIError, IndexError, ValueError):
                pass

        # 3. "Type" the reply (proportional to length)
        type_time = max(3, len(reply_text) // 40 * random.randint(2, 4))
        log(f"Composing reply... ({type_time}s)")
        await asyncio.sleep(type_time)

        # 4. Post the reply
        try:
            log(f"Posting reply to @{target_user} ({tweet_id})")
            result = await client.create_tweet(reply_text, reply_to=tweet_id)
            new_id = client.extract_tweet_id(result) or "unknown"

            # Like the original (small delay, natural)
            await asyncio.sleep(random.randint(2, 6))
            try:
                await client.favorite_tweet(tweet_id)
                rate.add_like()
                log(f"Liked original tweet {tweet_id}")
            except TwitterAPIError:
                pass

            rate.add_reply()
            record_reply_sent()
            sent += 1

            data["status"] = "sent"
            data["sent_at"] = datetime.now().isoformat()
            data["reply_tweet_id"] = new_id
            data["liked"] = True
            qf.write_text(json.dumps(data, indent=2))

            log_reply(tweet_id, new_id, target_user, reply_text)
            log(f"Reply sent: {new_id} -> @{target_user} ({rate.replies}/{MAX_REPLIES_PER_DAY} today)")

        except TwitterAPIError as e:
            log(f"ERROR posting reply to {tweet_id}: {e}")
            data["status"] = "error"
            data["error"] = str(e)
            qf.write_text(json.dumps(data, indent=2))

    return sent


def get_queue_status() -> dict:
    """Get current queue stats."""
    QUEUE_DIR.mkdir(parents=True, exist_ok=True)
    counts = {"queued": 0, "sent": 0, "error": 0}
    for qf in QUEUE_DIR.glob("*.json"):
        try:
            s = json.loads(qf.read_text()).get("status", "unknown")
            if s in counts:
                counts[s] += 1
        except Exception:
            pass
    return counts


# -- Search & Discover -----------------------------------------------------

async def find_opportunities(client: RnetTwitterClient, max_results: int = 15) -> list[dict]:
    """Search for engagement opportunities using rotated queries."""
    if not SEARCH_QUERIES:
        log("No search queries configured, skipping search")
        return []

    # Pick 2-3 random queries for this run
    queries = random.sample(SEARCH_QUERIES, min(3, len(SEARCH_QUERIES)))
    all_tweets = []

    for query in queries:
        log(f"Searching: {query[:60]}...")
        try:
            tweets = await client.search_tweets(query, count=30, product="Top")
            good = [t for t in tweets if is_good_target(t)]
            all_tweets.extend(good)
            log(f"  Found {len(tweets)} tweets, {len(good)} good targets")
        except TwitterAPIError as e:
            log(f"  Search error: {e}")

        # Small delay between searches
        await asyncio.sleep(random.randint(3, 8))

    # Deduplicate by tweet ID
    seen = set()
    unique = []
    for t in all_tweets:
        if t["id"] not in seen:
            seen.add(t["id"])
            unique.append(t)

    # Score and sort
    unique.sort(key=score_tweet, reverse=True)
    return unique[:max_results]


# -- Genuine Behavior: Browse Feed, Like, Retweet -------------------------

async def browse_feed(client: RnetTwitterClient, rate: RateState):
    """Browse home feed like a real person -- read, like some, retweet one or two.

    This is the key to not looking like a bot. A real person:
    - Opens their feed and scrolls through it
    - Likes interesting stuff randomly
    - Retweets 1-2 things they genuinely find valuable
    - Doesn't interact with every single tweet
    """
    log("Browsing home feed (genuine behavior)...")

    try:
        # Alternate between algorithmic and chronological feeds
        if random.random() > 0.5:
            feed = await client.get_home_timeline(count=30)
            feed_type = "algorithmic"
        else:
            feed = await client.get_home_latest(count=30)
            feed_type = "chronological"

        log(f"Loaded {len(feed)} tweets from {feed_type} feed")
    except TwitterAPIError as e:
        log(f"Failed to load feed: {e}")
        return

    if not feed:
        return

    # Simulate reading -- a real person doesn't interact with most tweets
    # Like ~20-30% of what they see, retweet ~5-10%
    liked = 0
    retweeted = 0

    # Shuffle to avoid always liking the top tweets
    browseable = list(feed)
    random.shuffle(browseable)

    for tweet in browseable:
        # Skip our own tweets
        if tweet.get("author", "").lower() == MY_HANDLE.lower():
            continue

        # Skip very low quality
        if tweet.get("views", 0) < 10:
            continue

        text = tweet.get("text", "")

        # Decide whether to like (20-30% chance for decent tweets)
        like_chance = 0.25
        if tweet.get("favorite_count", 0) > 20:
            like_chance = 0.35  # More likely to like popular stuff
        if tweet.get("favorite_count", 0) > 100:
            like_chance = 0.15  # But not obvious bandwagon-jumping on viral stuff

        if random.random() < like_chance and rate.can_like() and liked < MAX_LIKES_PER_RUN:
            try:
                await client.favorite_tweet(tweet["id"])
                rate.add_like()
                liked += 1
                log(f"Feed like: @{tweet['author']} -- {text[:60]}...")
                await asyncio.sleep(random.randint(3, 12))
            except TwitterAPIError:
                pass

        # Retweet ONLY niche-relevant content (never random stuff)
        is_niche_relevant = any(kw in text.lower() for kw in NICHE_KEYWORDS)

        if (is_niche_relevant
                and tweet.get("favorite_count", 0) > 10
                and random.random() < 0.3
                and rate.can_retweet()
                and retweeted < MAX_RETWEETS_PER_RUN):
            try:
                await client.retweet(tweet["id"])
                rate.add_retweet()
                retweeted += 1
                log(f"Retweeted: @{tweet['author']} -- {text[:60]}...")
                await asyncio.sleep(random.randint(5, 20))
            except TwitterAPIError:
                pass

    rate.add_feed_read()
    log(f"Feed browse done: liked {liked}, retweeted {retweeted} ({rate.feed_reads} feed reads today)")


async def like_search_results(client: RnetTwitterClient, tweets: list[dict], rate: RateState, count: int = 5):
    """Like some search result tweets without replying."""
    likeable = [t for t in tweets[MAX_REPLIES_PER_RUN:]]  # Skip top targets (those get replies)
    random.shuffle(likeable)

    liked = 0
    for tweet in likeable[:count]:
        if not rate.can_like():
            break

        try:
            await client.favorite_tweet(tweet["id"])
            rate.add_like()
            liked += 1
            log(f"Liked @{tweet['author']}'s tweet ({tweet['id']}) -- {tweet['text'][:50]}...")
            await asyncio.sleep(random.randint(5, 15))
        except TwitterAPIError:
            pass

    log(f"Liked {liked} search result tweets ({rate.likes}/{MAX_LIKES_PER_DAY} today)")


# -- Commands --------------------------------------------------------------

async def cmd_run():
    """Full engagement run: browse feed, drip-feed 1 queued reply, search, like, retweet."""
    log("=== ENGAGEMENT RUN STARTED ===")
    client = RnetTwitterClient()
    client.load_cookies(str(COOKIES_FILE))
    rate = RateState()

    qs = get_queue_status()
    log(f"Rate state: {rate.replies}/{MAX_REPLIES_PER_DAY} replies, "
        f"{rate.likes}/{MAX_LIKES_PER_DAY} likes, "
        f"{rate.retweets}/{MAX_RETWEETS_PER_DAY} RTs today | "
        f"Queue: {qs['queued']} pending, {qs['sent']} sent")

    # Step 1: Browse home feed first (like a real person opening Twitter)
    await browse_feed(client, rate)

    # Small pause between browsing and "working"
    await asyncio.sleep(random.randint(10, 30))

    # Step 2: Drip-feed 1 queued reply (if anti-burst timer allows)
    queue_sent = await process_queue(client, rate)
    log(f"Queue: {queue_sent} replies sent this run")

    # Step 3: Search for new opportunities
    if rate.can_reply():
        opportunities = await find_opportunities(client)
        log(f"Found {len(opportunities)} engagement opportunities")

        # Output opportunities as JSON for agent to draft replies
        if opportunities:
            output = []
            for i, t in enumerate(opportunities[:10]):
                output.append({
                    "rank": i + 1,
                    "score": score_tweet(t),
                    "id": t["id"],
                    "author": t["author"],
                    "text": t["text"][:280],
                    "likes": t["favorite_count"],
                    "replies": t["reply_count"],
                    "views": t["views"],
                    "url": t["url"],
                })
            print("\n=== TOP OPPORTUNITIES ===")
            print(json.dumps(output, indent=2))

            # Step 4: Like some search results too
            await like_search_results(client, opportunities, rate)
    else:
        log("Reply limit reached for today, skipping search")

    # Save last run timestamp
    LAST_RUN_FILE.write_text(json.dumps({
        "timestamp": datetime.now().isoformat(),
        "type": "full",
        "replies": rate.replies,
        "likes": rate.likes,
        "retweets": rate.retweets,
    }))

    qs = get_queue_status()
    summary = (f"Full run: {rate.replies} replies, {rate.likes} likes, "
               f"{rate.retweets} RTs, {rate.feed_reads} feed reads | "
               f"Queue: {qs['queued']} pending")
    log(f"=== RUN COMPLETE === {summary}")

    sync_to_convex("full_run", summary)
    update_daily_report(rate, "full", {"replies_sent": queue_sent})


async def cmd_browse():
    """Browse home feed only -- like and retweet as a genuine user."""
    client = RnetTwitterClient()
    client.load_cookies(str(COOKIES_FILE))
    rate = RateState()
    await browse_feed(client, rate)

    LAST_RUN_FILE.write_text(json.dumps({
        "timestamp": datetime.now().isoformat(),
        "type": "browse",
        "likes": rate.likes,
        "retweets": rate.retweets,
    }))

    sync_to_convex("browse", f"Feed browse: {rate.likes} likes, {rate.retweets} RTs")
    update_daily_report(rate, "browse")


async def cmd_wakeup():
    """Smart wake-up: decide what to do based on time, last run, and audience hours.

    This is the main entry point for the cron job. It figures out:
    1. How long since the last run?
    2. Is the target audience awake right now?
    3. Have we hit daily limits?

    Then it picks the right action:
    - Audience awake + haven't run in 4+ hours -> full run (browse + search + reply)
    - Audience awake + ran recently -> browse only (likes + RTs, stay active)
    - Audience asleep + haven't run today -> browse only (build genuine activity)
    - Audience asleep -> skip (don't waste engagement on empty hours)
    - Already maxed out today -> skip
    """
    from datetime import timezone

    now_utc = datetime.now(timezone.utc)
    hour_utc = now_utc.hour
    is_audience_awake = hour_utc in AUDIENCE_HOURS_UTC

    rate = RateState()

    # Check last run
    hours_since_last = 999
    last_type = "none"
    if LAST_RUN_FILE.exists():
        try:
            last = json.loads(LAST_RUN_FILE.read_text())
            last_time = datetime.fromisoformat(last["timestamp"])
            if last_time.tzinfo is None:
                from datetime import timezone as tz
                last_time = last_time.replace(tzinfo=tz.utc)
            hours_since_last = (now_utc - last_time).total_seconds() / 3600
            last_type = last.get("type", "unknown")
        except Exception:
            pass

    log(f"WAKEUP: UTC={hour_utc}:00, audience_awake={is_audience_awake}, "
        f"last_run={hours_since_last:.1f}h ago ({last_type}), "
        f"replies={rate.replies}/{MAX_REPLIES_PER_DAY}, "
        f"likes={rate.likes}/{MAX_LIKES_PER_DAY}")

    # Already maxed out
    if not rate.can_reply() and not rate.can_like():
        log("WAKEUP: Daily limits reached. Skipping.")
        print("Daily limits reached. Nothing to do.")
        return

    # Decision logic
    if hours_since_last < 2:
        # Even when skipping a full run, try to drip-feed 1 queued reply
        qs = get_queue_status()
        if qs["queued"] > 0 and can_send_reply_now():
            log("WAKEUP: Ran recently, but drip-feeding 1 queued reply")
            client = RnetTwitterClient()
            client.load_cookies(str(COOKIES_FILE))
            await process_queue(client, rate)
        else:
            log("WAKEUP: Ran less than 2 hours ago. Skipping.")
            print("Ran recently. Skipping.")

    elif hours_since_last >= 4 and rate.can_reply():
        log(f"WAKEUP: Last run was {hours_since_last:.1f}h ago -> FULL RUN")
        await cmd_run()

    elif hours_since_last >= 2:
        # Browse + drip-feed 1 queued reply
        log(f"WAKEUP: Last run was {hours_since_last:.1f}h ago -> BROWSE + DRIP")
        await cmd_browse()
        # After browsing, try to send 1 queued reply
        qs = get_queue_status()
        if qs["queued"] > 0 and can_send_reply_now():
            client = RnetTwitterClient()
            client.load_cookies(str(COOKIES_FILE))
            await process_queue(client, rate)

    else:
        log("WAKEUP: No action needed.")
        print("No action needed.")

    # Send daily digest at end of audience day (UTC 4-5)
    if hour_utc in [4, 5] and rate.replies > 0:
        send_daily_digest()


async def cmd_queue():
    """Process queued replies only."""
    client = RnetTwitterClient()
    client.load_cookies(str(COOKIES_FILE))
    rate = RateState()
    sent = await process_queue(client, rate)
    log(f"Queue processed: {sent} replies sent")


async def cmd_search(query: str):
    """Search and print results."""
    client = RnetTwitterClient()
    client.load_cookies(str(COOKIES_FILE))

    tweets = await client.search_tweets(query, count=20, product="Top")
    good = [t for t in tweets if is_good_target(t)]
    good.sort(key=score_tweet, reverse=True)

    print(f"\n=== Search: {query} === ({len(good)} targets from {len(tweets)} results)")
    for i, t in enumerate(good[:10]):
        print(f"\n  [{i+1}] @{t['author']} (score: {score_tweet(t):.0f})")
        print(f"      {t['text'][:120]}...")
        print(f"      likes={t['favorite_count']} replies={t['reply_count']} views={t['views']}")
        print(f"      {t['url']}")


async def cmd_like(tweet_id: str):
    """Like a tweet."""
    client = RnetTwitterClient()
    client.load_cookies(str(COOKIES_FILE))
    rate = RateState()

    if not rate.can_like():
        print(f"Like limit reached ({rate.likes}/{MAX_LIKES_PER_DAY})")
        return

    await client.favorite_tweet(tweet_id)
    rate.add_like()
    log(f"Liked tweet {tweet_id} ({rate.likes}/{MAX_LIKES_PER_DAY} today)")


async def cmd_retweet(tweet_id: str):
    """Retweet a tweet."""
    client = RnetTwitterClient()
    client.load_cookies(str(COOKIES_FILE))
    rate = RateState()

    if not rate.can_retweet():
        print(f"Retweet limit reached ({rate.retweets}/{MAX_RETWEETS_PER_DAY})")
        return

    await client.retweet(tweet_id)
    rate.add_retweet()
    log(f"Retweeted {tweet_id} ({rate.retweets}/{MAX_RETWEETS_PER_DAY} today)")


async def cmd_reply(tweet_id: str, text: str):
    """Reply to a tweet -- queues it for drip-feed instead of posting immediately."""
    rate = RateState()
    if not rate.can_reply():
        print(f"Reply limit reached ({rate.replies}/{MAX_REPLIES_PER_DAY})")
        return

    # Queue it for drip-feed
    qf = queue_reply(tweet_id, "?", text)
    qs = get_queue_status()
    print(f"Reply queued -> {qf.name} ({qs['queued']} in queue)")
    print(f"It will be sent on the next wakeup/run when anti-burst timer allows.")


async def cmd_reply_now(tweet_id: str, text: str):
    """Reply immediately -- bypasses queue but still enforces anti-burst."""
    rate = RateState()
    if not rate.can_reply():
        print(f"Reply limit reached ({rate.replies}/{MAX_REPLIES_PER_DAY})")
        return

    if not can_send_reply_now():
        mins = get_minutes_since_last_reply()
        print(f"Anti-burst: last reply {mins:.0f}m ago, need {REPLY_SPACING_MINUTES[0]}m. Queuing instead.")
        queue_reply(tweet_id, "?", text)
        return

    client = RnetTwitterClient()
    client.load_cookies(str(COOKIES_FILE))

    # Simulate reading + typing
    await asyncio.sleep(random.randint(5, 12))

    result = await client.create_tweet(text, reply_to=tweet_id)
    new_id = client.extract_tweet_id(result) or "unknown"
    rate.add_reply()
    record_reply_sent()
    log_reply(tweet_id, new_id, "?", text)
    log(f"Reply posted: {new_id} ({rate.replies}/{MAX_REPLIES_PER_DAY} today)")

    try:
        await client.favorite_tweet(tweet_id)
        rate.add_like()
    except TwitterAPIError:
        pass


async def cmd_health():
    """Account health check."""
    client = RnetTwitterClient()
    client.load_cookies(str(COOKIES_FILE))

    user = await client.get_user_by_screen_name(MY_HANDLE)
    followers = user.get("followers_count", 0)
    following = user.get("friends_count", 0)
    ratio = following / max(followers, 1)
    tweets_count = user.get("statuses_count", 0)

    # Get recent tweets
    tweets = await client.get_user_tweets(user["rest_id"], count=20)

    media_count = sum(1 for t in tweets if "media" in t.get("text", "").lower() or "http" in t.get("text", ""))
    media_pct = (media_count / max(len(tweets), 1)) * 100

    # TweepCred estimation
    if ratio < 0.6:
        cred = "65+ (healthy)"
        treatment = "All tweets considered"
    elif ratio < 2.0:
        cred = "40-65 (limited)"
        treatment = "Limited consideration"
    elif ratio < 5.0:
        cred = "20-40 (penalty)"
        treatment = "Severe penalty"
    else:
        cred = "<20 (critical)"
        treatment = "Only 3 tweets max shown"

    rate = RateState()

    print(f"""
=== @{MY_HANDLE} Health Report ===

Followers:   {followers}
Following:   {following}
Ratio:       {ratio:.2f} (target: < 2.0, ideal: < 0.6)
Total Tweets: {tweets_count}
Recent Tweets: {len(tweets)}

TweepCred:   {cred}
Algorithm:   {treatment}

Today's Activity:
  Replies:   {rate.replies}/{MAX_REPLIES_PER_DAY}
  Likes:     {rate.likes}/{MAX_LIKES_PER_DAY}
  Retweets:  {rate.retweets}/{MAX_RETWEETS_PER_DAY}
  Feed reads: {rate.feed_reads}

Action Items:
{f'  WARNING: RATIO TOO HIGH -- unfollow {int(following - followers * 0.6)} accounts to reach 0.6' if ratio > 0.6 else '  OK: Ratio is healthy'}
{f'  WARNING: Need more media tweets (currently ~{media_pct:.0f}%, target: >50%)' if media_pct < 50 else '  OK: Media percentage good'}
""")


# -- Main ------------------------------------------------------------------

async def cmd_status():
    """Show current pipeline status."""
    rate = RateState()
    qs = get_queue_status()
    mins_since = get_minutes_since_last_reply()
    can_reply = can_send_reply_now()

    hours_since_run = 999
    if LAST_RUN_FILE.exists():
        try:
            last = json.loads(LAST_RUN_FILE.read_text())
            last_time = datetime.fromisoformat(last["timestamp"])
            hours_since_run = (datetime.now() - last_time).total_seconds() / 3600
        except Exception:
            pass

    print(f"""
=== Twitter Pipeline Status ===

Daily Limits:
  Replies:   {rate.replies}/{MAX_REPLIES_PER_DAY}
  Likes:     {rate.likes}/{MAX_LIKES_PER_DAY}
  Retweets:  {rate.retweets}/{MAX_RETWEETS_PER_DAY}
  Feed reads: {rate.feed_reads}

Queue:
  Pending:   {qs['queued']}
  Sent:      {qs['sent']}
  Errors:    {qs['error']}

Anti-Burst:
  Last reply:     {mins_since:.0f}m ago
  Min spacing:    {REPLY_SPACING_MINUTES[0]}m
  Can reply now:  {'YES' if can_reply else 'NO -- waiting'}

Timing:
  Last run:       {hours_since_run:.1f}h ago
  Max 1 reply/run (drip-feed mode)
""")


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        return

    cmd = sys.argv[1]

    if cmd == "wakeup":
        asyncio.run(cmd_wakeup())
    elif cmd == "run":
        asyncio.run(cmd_run())
    elif cmd == "browse":
        asyncio.run(cmd_browse())
    elif cmd == "queue":
        asyncio.run(cmd_queue())
    elif cmd == "search":
        query = sys.argv[2] if len(sys.argv) > 2 else "AI agent lang:en -filter:replies"
        asyncio.run(cmd_search(query))
    elif cmd == "like":
        asyncio.run(cmd_like(sys.argv[2]))
    elif cmd == "retweet":
        asyncio.run(cmd_retweet(sys.argv[2]))
    elif cmd == "reply":
        asyncio.run(cmd_reply(sys.argv[2], sys.argv[3]))
    elif cmd == "reply-now":
        asyncio.run(cmd_reply_now(sys.argv[2], sys.argv[3]))
    elif cmd == "health":
        asyncio.run(cmd_health())
    elif cmd == "status":
        asyncio.run(cmd_status())
    elif cmd == "digest":
        send_daily_digest()
    else:
        print(f"Unknown command: {cmd}")
        print(__doc__)


if __name__ == "__main__":
    main()
