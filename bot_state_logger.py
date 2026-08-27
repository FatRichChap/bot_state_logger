#!/usr/bin/env python3
"""
bot_state_logger.py v3.17.0 (FIX: deals dump now streams to JSON Lines
instead of building one giant in-memory JSON blob — fixes MemoryError on
large fleets, millions of deals no longer need to fit in RAM at once)
Author: FatRichCunt (https://github.com/FatRichCunt)
────────────────────────────────────────────────────────
3Commas Bot Snapshot • Restore • Blacklist • Zombie Revive • Pairs Sync • History Dump

Key features:
  • Snapshot bot fleet + global blacklist (CSV + JSON)
  • JSON captures ALL fields for complete bot backup
  • Creates BOTH 'latest_state.json' AND a dated JSON file for history
  • Restore bot enabled/disabled state + global blacklist (undo /stop_all_long_bots, /stop_all_short_bots)
  • Zombie revive cycles bots: DISABLE → pause → ENABLE
  • **NEW v3.7: Pairs sync - update bot pairs from exchange market data**
    - Fetches active trading pairs from exchange (via 3Commas API)
    - Syncs "All-USDT" and "All-BTC" multi-pair bots to current pairs
    - Flags single-pair and subset bots with inactive/missing pairs
    - Supports --dry-run to preview changes
  • Dual API key support (READ vs WRITE keys)
  • Adaptive backoff on rate-limit / access_denied
  • Safe retry loops around all write operations

Environment (.env):
  THREECOMMAS_API_KEY_READ=...
  THREECOMMAS_API_SECRET_READ=...
  THREECOMMAS_API_KEY_WRITE=...
  THREECOMMAS_API_SECRET_WRITE=...
  (fallbacks: THREECOMMAS_API_KEY / THREECOMMAS_API_SECRET)

Usage:
  python bot_state_logger.py                              # snapshot
  python bot_state_logger.py --restore --dry-run          # preview restore
  python bot_state_logger.py --restore                    # apply restore
  python bot_state_logger.py --revive-zombies --dry-run   # preview zombie revival
  python bot_state_logger.py --revive-zombies             # revive enabled bots
  python bot_state_logger.py --revive-zombies --all       # revive ALL enabled bots
  python bot_state_logger.py --sync-pairs --dry-run       # preview pairs sync
  python bot_state_logger.py --sync-pairs                 # sync All-USDT/BTC bots
  python bot_state_logger.py --sync-pairs --quote BTC     # sync only BTC quote bots
  python bot_state_logger.py --sync-pairs --check-all     # also check single/subset bots
  python bot_state_logger.py --dump-history --dry-run     # preview history dump scope
  python bot_state_logger.py --dump-history               # full deal history extraction
  python bot_state_logger.py --dump-history --bot-id 123  # dump history for one bot only
  python bot_state_logger.py --resume-deals <dir>         # continue an interrupted deals dump
  python bot_state_logger.py --version                    # show version / build history
"""

import os
import csv
import json
import time
import hashlib
import argparse
from datetime import datetime, UTC, timedelta
from pathlib import Path
from typing import List, Dict, Tuple, Optional, Set

from dotenv import load_dotenv
from py3cw.request import Py3CW

# ────────────────────────────────
# Version & Build Tracking
# ────────────────────────────────
# Human-set semantic version — bump deliberately on feature/fix releases
VERSION = "3.17.0"

# Auto-incremented build number — detected by hashing the source file.
# On each run, if the source SHA256 differs from the stored hash, the
# build number increments and the change is logged in .build_meta.json.
_SCRIPT_PATH = Path(__file__).resolve()
_BUILD_META_FILE = _SCRIPT_PATH.parent / ".build_meta.json"


def _check_build() -> Tuple[int, str]:
    """
    Hash the source file and compare to stored hash.
    If changed → increment build number and log the timestamp.
    Returns: (build_number, full_version_string)
    """
    source_bytes = _SCRIPT_PATH.read_bytes()
    current_hash = hashlib.sha256(source_bytes).hexdigest()

    meta = {"build": 0, "hash": "", "history": []}
    if _BUILD_META_FILE.exists():
        try:
            meta = json.loads(_BUILD_META_FILE.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            pass  # Corrupted file — reinitialise

    if current_hash != meta.get("hash", ""):
        meta["build"] = meta.get("build", 0) + 1
        meta["hash"] = current_hash
        meta.setdefault("history", []).append({
            "build": meta["build"],
            "version": VERSION,
            "timestamp": datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "hash": current_hash[:12]
        })
        try:
            _BUILD_META_FILE.write_text(json.dumps(meta, indent=2), encoding="utf-8")
        except OSError:
            pass  # Read-only filesystem — skip silently

    return meta.get("build", 0), f"v{VERSION} (build {meta.get('build', 0)})"


BUILD_NUMBER, FULL_VERSION = _check_build()

# ────────────────────────────────
# Load environment and API clients
# ────────────────────────────────

load_dotenv(dotenv_path=Path(__file__).parent / ".env")

READ_KEY     = os.getenv("THREECOMMAS_API_KEY_READ")    or os.getenv("THREECOMMAS_API_KEY")
READ_SECRET  = os.getenv("THREECOMMAS_API_SECRET_READ") or os.getenv("THREECOMMAS_API_SECRET")
WRITE_KEY    = os.getenv("THREECOMMAS_API_KEY_WRITE")   or os.getenv("THREECOMMAS_API_KEY")
WRITE_SECRET = os.getenv("THREECOMMAS_API_SECRET_WRITE")or os.getenv("THREECOMMAS_API_SECRET")

if not READ_KEY or not READ_SECRET:
    raise SystemExit("❌ Missing THREECOMMAS_API_KEY[_READ] / SECRET in .env")

p3cw_read = Py3CW(key=READ_KEY,  secret=READ_SECRET,
    request_options={"request_timeout":60,"nr_of_retries":3,"retry_status_codes":[502,429,524],"retry_backoff_factor":0.5})
p3cw_write = Py3CW(key=WRITE_KEY, secret=WRITE_SECRET,
    request_options={"request_timeout":60,"nr_of_retries":3,"retry_status_codes":[502,429,524],"retry_backoff_factor":0.5})

# ────────────────────────────────
# Runtime / Policy Constants
# ────────────────────────────────
OUTDIR = Path("./logs"); OUTDIR.mkdir(exist_ok=True)
SNAPSHOT_FILE_DEFAULT = OUTDIR / "latest_state.json" 
WRITE_THROTTLE_SEC    = 0.6   # delay between API writes
REVIVE_PAUSE_SEC      = 1.0   # pause between stop and start during zombie revive
BACKOFF_BASE          = 1.0   # initial delay after rate-limit
BACKOFF_INCREMENT     = 0.5   # increment added per retry
BACKOFF_MAX           = 2.5   # maximum delay cap
MAX_RETRY_ATTEMPTS    = 4     # total retries for bot/blacklist/zombie ops
JSON_INDENT           = 2     # JSON pretty-print indent
CSV_ENCODING          = "utf-8"
READ_THROTTLE_SEC     = 0.35  # delay between API reads (gentler than writes)
DEALS_PAGE_SIZE       = 1000  # max deals per page (API max)
DEALS_MAX_PAGE_RETRIES= 6     # retries for a single deals page before giving up
DEALS_RETRY_BASE_SEC  = 5     # first retry wait for a failed deals page
DEALS_RETRY_MAX_SEC   = 60    # cap on per-page retry wait
HISTORY_DIR = OUTDIR / "history"; HISTORY_DIR.mkdir(exist_ok=True)

# Keys to exclude when creating/updating bots
BOT_CREATE_EXCLUDE_KEYS = {
    "id", "finished_deals_count", "deals_count", "current_active_deals", 
    "reserved_base_fiat", "volume_traded_btc", "pair_category", "quote_family", 
    "pair_count", "created_at", "updated_at", "deleted_at", "api_key_id",
    "is_enabled", "active_deals_count", "deletable?", "active_deals_usd_profit",
    "finished_deals_profit_usd", "account_name", "type"
}

# Cache for market pairs (to avoid repeated API calls)
_market_pairs_cache: Dict[str, Set[str]] = {}

# ────────────────────────────────
# Utility helpers
# ────────────────────────────────

def utcstamp_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")

def safe_ts(ts: str) -> str:
    return ts.replace(":", "-")

def write_json(path: Path, data: dict):
    path.write_text(json.dumps(data, indent=JSON_INDENT), encoding="utf-8")

def write_csv(path: Path, headers: List[str], rows: List[List]):
    with path.open("w", newline="", encoding=CSV_ENCODING) as f:
        w = csv.writer(f); w.writerow(headers); w.writerows(rows)

def write_csv_streaming(path: Path, headers: List[str], row_iterable):
    """Write CSV rows from an iterable/generator, one at a time.

    Use this instead of write_csv() whenever the row count could run into
    the hundreds of thousands+ — building the full rows list first (as
    write_csv requires) doubles memory unnecessarily for datasets that
    large.
    """
    with path.open("w", newline="", encoding=CSV_ENCODING) as f:
        w = csv.writer(f)
        w.writerow(headers)
        for row in row_iterable:
            w.writerow(row)

def rate_limit_like(err_msg: Optional[str]) -> bool:
    if not err_msg: return False
    m = str(err_msg).lower()
    return any(x in m for x in ("access_denied","too many","429"))

def adaptive_backoff_sleep(current_delay: float, attempt_index: int) -> float:
    next_delay = min(current_delay + BACKOFF_INCREMENT, BACKOFF_MAX)
    print(f"⚠️  API rate limit detected (attempt {attempt_index+1}) — waiting {next_delay:.1f}s...")
    time.sleep(next_delay); return next_delay

# ────────────────────────────────
# API accessors
# ────────────────────────────────

def fetch_all_bots() -> List[dict]:
    """Fetch all bots from 3Commas."""
    bots, offset, limit = [], 0, 100
    while True:
        try:
            err, data = p3cw_read.request(entity="bots", action="index", payload={"limit":limit,"offset":offset})
        except Exception:
            err, data = p3cw_read.request(entity="bots", payload={"limit":limit,"offset":offset})
        if err: raise SystemExit(f"❌ API error (bots): {err}")
        if not data: break
        bots.extend(data)
        if len(data) < limit: break
        offset += limit
    return bots

def fetch_global_blacklist_direct() -> List[str]:
    """Fetch global pairs blacklist."""
    err, data = p3cw_read.request(entity="bots", action="pairs_black_list")
    if err: raise RuntimeError(err)
    if isinstance(data, dict) and "pairs" in data: return list(dict.fromkeys(data["pairs"]))
    if isinstance(data, list): return list(dict.fromkeys(data))
    return []

def fetch_market_pairs(market_code: str) -> Set[str]:
    """
    Fetch all available trading pairs for a given market (exchange).
    Uses caching to avoid repeated API calls.
    
    Args:
        market_code: Exchange market code (e.g., 'binance', 'binance_futures')
    
    Returns:
        Set of pair strings in 3Commas format (e.g., 'USDT_BTC', 'USDT_ETH')
    """
    global _market_pairs_cache
    
    if market_code in _market_pairs_cache:
        return _market_pairs_cache[market_code]
    
    print(f"📡 Fetching market pairs for {market_code}...")
    
    err, data = p3cw_read.request(
        entity="accounts",
        action="market_pairs",
        payload={"market_code": market_code}
    )
    
    if err:
        print(f"⚠️  Could not fetch pairs for {market_code}: {err}")
        return set()
    
    # Filter and validate pairs
    valid_pairs = set()
    invalid_count = 0
    
    for pair in (data if isinstance(data, list) else []):
        # Validate pair format: QUOTE_BASE
        if not isinstance(pair, str) or "_" not in pair:
            invalid_count += 1
            continue
        
        parts = pair.split("_")
        if len(parts) != 2:
            invalid_count += 1
            continue
        
        quote, base = parts
        
        # Skip if quote or base is empty
        if not quote or not base:
            invalid_count += 1
            continue
        
        # Skip non-ASCII pairs (e.g. Chinese character token names like 币安人生).
        # 3Commas displays these in the UI but the API update endpoint strips the
        # unicode characters, resulting in "USDT_" (empty base) → record_invalid error.
        try:
            pair.encode("ascii")
        except UnicodeEncodeError:
            invalid_count += 1
            continue

        # Skip if base contains only numbers or special chars
        if not any(c.isalpha() for c in base):
            invalid_count += 1
            continue
        
        valid_pairs.add(pair)
    
    _market_pairs_cache[market_code] = valid_pairs
    print(f"   Found {len(valid_pairs)} valid pairs for {market_code}" + 
          (f" (filtered {invalid_count} invalid)" if invalid_count else ""))
    return valid_pairs

def get_exchange_market_code(account_id: int) -> Optional[str]:
    """
    Get the market code for a given account ID.
    This requires fetching account info.
    """
    err, data = p3cw_read.request(
        entity="accounts",
        action="",
        action_id=str(account_id)
    )
    
    if err or not data:
        return None
    
    # The market_code is typically in the account data
    return data.get("market_code") or data.get("exchange_name")

# ────────────────────────────────
# Pair categorisation
# ────────────────────────────────

def extract_quote_currency(pair: str) -> Optional[str]:
    """Extract quote currency from a pair like 'USDT_BTC' -> 'USDT'."""
    if "_" in pair:
        return pair.split("_")[0]
    return None

def categorize_pairs(pairs: List[str]) -> Tuple[str, Optional[str], int]:
    """
    Categorize a bot's pairs configuration.
    
    Returns: (category, quote_currency, pair_count)
    
    Categories:
    - "Single Pair": Bot trades only one pair
    - "Multi-USDT" / "Multi-BTC" / etc.: Bot trades multiple pairs, all with same quote
    - "Mixed Quotes": Bot trades pairs with different quote currencies (rare, needs manual review)
    - "Undefined / Special": Empty or unparseable pairs
    """
    if not pairs: 
        return ("Undefined / Special", None, 0)
    
    count = len(pairs)
    
    # Extract quote currencies (first part before underscore)
    # e.g., "USDT_BTC" -> quote is "USDT"
    quotes = set()
    for p in pairs:
        if "_" in p:
            quote_part = p.split("_")[0]
            if quote_part:
                quotes.add(quote_part)
    
    # If we couldn't extract any quotes, it's undefined
    if not quotes:
        return ("Undefined / Special", None, count)
    
    # If multiple different quote currencies, it's mixed (rare)
    if len(quotes) > 1: 
        return ("Mixed Quotes", None, count)
    
    # Single quote currency
    quote = list(quotes)[0]
    
    if count == 1: 
        return ("Single Pair", quote, count)
    else:
        # Multiple pairs, all same quote -> this is a multi-pair bot to sync
        return (f"Multi-{quote}", quote, count)

def get_pairs_for_quote(all_pairs: Set[str], quote: str) -> Set[str]:
    """Filter pairs by quote currency."""
    return {p for p in all_pairs if p.startswith(f"{quote}_")}

# ────────────────────────────────
# Snapshot creation
# ────────────────────────────────

def snapshot_state():
    """Create a snapshot of all bots and global blacklist."""
    bots = fetch_all_bots(); blacklist = fetch_global_blacklist_direct(); ts = utcstamp_iso()
    
    csv_path = OUTDIR / f"bot_state_log_{safe_ts(ts)}.csv"
    dated_json_path = OUTDIR / f"bot_state_log_{safe_ts(ts)}.json"
    latest_json_path = SNAPSHOT_FILE_DEFAULT
    
    rows, bots_json, category_counts = [], [], {}
    for b in bots:
        pairs = b.get("pairs",[]) or []; category, quote, count = categorize_pairs(pairs)
        strategy = b.get("strategy",""); enabled = bool(b.get("is_enabled",False))
        category_counts[category] = category_counts.get(category,0)+1
        
        rows.append([ts,b.get("id"),b.get("name"),strategy,enabled,category,quote or "",count,",".join(pairs)])
        
        bot_data = b.copy()
        bot_data["pair_category"] = category
        bot_data["quote_family"]  = quote
        bot_data["pair_count"]    = count
        bot_data["is_enabled"]    = enabled
        bots_json.append(bot_data)
        
    json_data = {"version":FULL_VERSION,"timestamp":ts,"bots":bots_json,"global_blacklist":{"pair_count":len(blacklist),"pairs":blacklist}}
    
    write_csv(csv_path,
        ["timestamp","id","name","strategy","enabled","pair_category","quote_family","pair_count","pairs"], rows)
    write_json(latest_json_path, json_data)
    write_json(dated_json_path, json_data)
    
    print(f"✅ Snapshot complete at {ts}  [{FULL_VERSION}]")
    print(f"Total bots: {len(bots)} | Active: {sum(1 for b in bots if b.get('is_enabled'))}")
    print(f"Global blacklist → {len(blacklist)} pairs")
    if category_counts:
        summary = " | ".join(f"{k}={v}" for k,v in sorted(category_counts.items()))
        print(f"Pair category summary: {summary}")
    print(f"CSV: {csv_path}\nJSON (Latest): {latest_json_path}\nJSON (Dated): {dated_json_path}")

# ────────────────────────────────
# Core bot ops with retries/backoff
# ────────────────────────────────

def _bot_op(bot_id: str, op: str) -> Tuple[bool, str]:
    """Execute a bot operation with retry logic."""
    backoff_delay = BACKOFF_BASE; last_err_msg = ""
    for attempt in range(MAX_RETRY_ATTEMPTS):
        try:
            err, data = p3cw_write.request(entity="bots", action=op, action_id=str(bot_id))
            if not err: 
                return True, ""
            last_err_msg = str(err)
        except Exception as e:
            last_err_msg = str(e)
            try:
                err, data = p3cw_write.request(entity="bots", action="", additional_path=f"{bot_id}/{op}")
                if not err: 
                    return True, ""
                last_err_msg = str(err)
            except Exception as e2: 
                last_err_msg = str(e2)
        
        if rate_limit_like(last_err_msg): 
            backoff_delay = adaptive_backoff_sleep(backoff_delay, attempt)
        else: 
            time.sleep(backoff_delay)
    return False, last_err_msg

def _update_bot(bot_id: str, payload: dict) -> Tuple[bool, str]:
    """Update a bot's configuration with retry logic."""
    backoff_delay = BACKOFF_BASE
    last_err_msg = ""
    
    for attempt in range(MAX_RETRY_ATTEMPTS):
        try:
            err, data = p3cw_write.request(
                entity="bots",
                action="update",
                action_id=str(bot_id),
                payload=payload
            )
            if not err:
                return True, ""
            last_err_msg = str(err)
        except Exception as e:
            last_err_msg = str(e)
        
        if rate_limit_like(last_err_msg):
            backoff_delay = adaptive_backoff_sleep(backoff_delay, attempt)
        else:
            time.sleep(backoff_delay)
    
    return False, last_err_msg

def update_global_blacklist(pairs: List[str]) -> Tuple[bool, str]:
    """Update global blacklist with retry logic."""
    if not pairs: return True,"No pairs to add."
    csv_pairs = ",".join(pairs); backoff_delay = BACKOFF_BASE; last_err_msg = ""
    for attempt in range(MAX_RETRY_ATTEMPTS):
        try:
            err,_ = p3cw_write.request(entity="bots", action="update_pairs_black_list", payload={"pairs":csv_pairs})
            if not err: return True,f"Added {len(pairs)} pair(s) to blacklist."
            last_err_msg = str(err)
        except Exception as e: last_err_msg = str(e)
        if rate_limit_like(last_err_msg): backoff_delay = adaptive_backoff_sleep(backoff_delay, attempt)
        else: time.sleep(backoff_delay)
    return False,f"Failed after retries: {last_err_msg}"

# ────────────────────────────────
# Restore state
# ────────────────────────────────

def restore_state(snapshot_path: Path, dry_run: bool = True):
    """Restore bot enabled/disabled states from snapshot."""
    if not snapshot_path.exists(): raise SystemExit(f"❌ Snapshot file not found: {snapshot_path}")
    snap = json.loads(snapshot_path.read_text(encoding="utf-8"))
    desired_bots = snap.get("bots",[]); target_blacklist = (snap.get("global_blacklist") or {}).get("pairs",[])
    current = fetch_all_bots(); current_by_id = {str(b.get("id")):b for b in current}
    want_enabled_ids  = {str(b["id"]) for b in desired_bots if b.get("is_enabled")}
    want_disabled_ids = {str(b["id"]) for b in desired_bots if not b.get("is_enabled")}
    now_enabled_ids   = {str(b["id"]) for b in current if b.get("is_enabled")}
    now_disabled_ids  = {str(b["id"]) for b in current if not b.get("is_enabled")}
    to_enable_ids = sorted(list(want_enabled_ids - now_enabled_ids))
    to_disable_ids= sorted(list(want_disabled_ids - now_disabled_ids))
    to_enable = [current_by_id[i] for i in to_enable_ids if i in current_by_id]
    to_disable= [current_by_id[i] for i in to_disable_ids if i in current_by_id]
    print(f"🔧 Restoring from {snapshot_path.name}")
    print(f"Would enable: {len(to_enable)} | Would disable: {len(to_disable)}")
    print(f"Target global blacklist size: {len(target_blacklist)}")
    if dry_run:
        for b in to_enable:  print(f"  [+] Would enable: {b.get('name')} (id {b.get('id')})")
        for b in to_disable: print(f"  [-] Would disable: {b.get('name')} (id {b.get('id')})")
        print("💤 Dry-run only; no API calls made."); return
    for b in to_enable:
        ok,msg=_bot_op(str(b.get("id")),"enable")
        print(f"  {'↻ Enabled' if ok else '⚠️ Enable failed for'} {b.get('name')}{'' if ok else ': '+msg}")
        time.sleep(WRITE_THROTTLE_SEC)
    for b in to_disable:
        ok,msg=_bot_op(str(b.get("id")),"disable")
        print(f"  {'⛔ Disabled' if ok else '⚠️ Disable failed for'} {b.get('name')}{'' if ok else ': '+msg}")
        time.sleep(WRITE_THROTTLE_SEC)
    desired_pairs=set(target_blacklist)
    try: current_pairs=set(fetch_global_blacklist_direct())
    except Exception as e: print(f"⚠️  Could not fetch current blacklist: {e}"); current_pairs=set()
    to_add=sorted(desired_pairs - current_pairs)
    if not to_add: print("✅ Blacklist already up-to-date.")
    else:
        ok,msg=update_global_blacklist(to_add)
        print(f"{'✅' if ok else '❌'} Blacklist update: {msg}")

# ────────────────────────────────
# Revive zombie bots
# ────────────────────────────────

def _revive_single_bot(bot_id: str, bot_name: str) -> Tuple[bool, str]:
    """Revive a single bot by cycling: DISABLE → pause → ENABLE."""
    errors = []
    
    ok, err = _bot_op(bot_id, "disable")
    if not ok:
        errors.append(f"disable failed: {err}")
    
    time.sleep(REVIVE_PAUSE_SEC)
    
    ok, err = _bot_op(bot_id, "enable")
    if not ok:
        errors.append(f"enable failed: {err}")
        return False, "; ".join(errors)
    
    time.sleep(WRITE_THROTTLE_SEC)
    
    if errors:
        return True, f"revived with warnings: {'; '.join(errors)}"
    return True, "revived successfully"


def revive_zombie_bots(snapshot_path: Path, dry_run: bool = True, revive_all: bool = False):
    """Revive bots by cycling DISABLE → pause → ENABLE."""
    if revive_all:
        print("🔄 Fetching current bot state...")
        current_bots = fetch_all_bots()
        bots_to_revive = [b for b in current_bots if b.get("is_enabled")]
        print(f"🧟 Found {len(bots_to_revive)} enabled bot(s) to revive (--all mode)")
    else:
        if not snapshot_path.exists(): 
            raise SystemExit(f"❌ Snapshot not found: {snapshot_path}")
        
        snap = json.loads(snapshot_path.read_text(encoding="utf-8"))
        snapshot_bots = snap.get("bots", [])
        bots_to_revive = [b for b in snapshot_bots if b.get("is_enabled")]
        print(f"🧟 Found {len(bots_to_revive)} enabled bot(s) in snapshot to revive")
    
    if not bots_to_revive:
        print("✅ No bots to revive.")
        return
    
    if dry_run:
        print("\n📋 Bots that would be revived (DISABLE → pause → ENABLE cycle):")
        for b in bots_to_revive:
            print(f"  [↻] {b.get('name')} (id: {b.get('id')})")
        print(f"\n💤 Dry-run only; no API calls made.")
        print(f"   Run without --dry-run to actually revive these {len(bots_to_revive)} bot(s).")
        return
    
    print(f"\n🚀 Starting zombie revival for {len(bots_to_revive)} bot(s)...")
    print("   Each bot will be: DISABLED → pause ({:.1f}s) → ENABLED\n".format(REVIVE_PAUSE_SEC))
    
    success_count = 0
    fail_count = 0
    
    for i, b in enumerate(bots_to_revive, 1):
        bot_id = str(b.get("id"))
        bot_name = b.get("name", f"Bot {bot_id}")
        
        print(f"[{i}/{len(bots_to_revive)}] Reviving: {bot_name} (id: {bot_id})...", end=" ", flush=True)
        
        ok, msg = _revive_single_bot(bot_id, bot_name)
        
        if ok:
            success_count += 1
            if "warning" in msg.lower():
                print(f"⚠️ {msg}")
            else:
                print(f"✅ {msg}")
        else:
            fail_count += 1
            print(f"❌ {msg}")
        
        if i < len(bots_to_revive):
            time.sleep(WRITE_THROTTLE_SEC)
    
    print(f"\n{'─' * 50}")
    print(f"🏁 Zombie revival complete!")
    print(f"   ✅ Successful: {success_count}")
    print(f"   ❌ Failed: {fail_count}")
    print(f"   📊 Total: {len(bots_to_revive)}")

# ────────────────────────────────
# Pairs Sync (NEW in v3.7)
# ────────────────────────────────

def sync_pairs(dry_run: bool = True, quote_filter: Optional[str] = None, check_all: bool = False, bot_id_filter: Optional[int] = None):
    """
    Sync bot pairs with current exchange market pairs.
    
    - For multi-pair bots (all same quote): update to full current pairs list
    - For single-pair bots: optionally flag any inactive/delisted pairs
    
    Args:
        dry_run: If True, only show what would be done
        quote_filter: If set, only sync bots with this quote currency (e.g., 'USDT', 'BTC')
        check_all: If True, also check single-pair bots for inactive pairs
        bot_id_filter: If set, only sync this specific bot ID (for testing)
    """
    print("🔄 Fetching current bot state...")
    bots = fetch_all_bots()
    blacklist = set(fetch_global_blacklist_direct())
    
    print(f"📊 Found {len(bots)} bots total")
    print(f"🚫 Global blacklist has {len(blacklist)} pairs")
    
    # Group bots by account_id to fetch market pairs efficiently
    bots_by_account: Dict[int, List[dict]] = {}
    for b in bots:
        acc_id = b.get("account_id")
        if acc_id:
            bots_by_account.setdefault(acc_id, []).append(b)
    
    # Track what we find
    multi_quote_bots = []    # Bots with multiple pairs, same quote -> sync these
    single_pair_bots = []    # Single pair bots
    mixed_bots = []          # Mixed quote bots (skip)
    undefined_bots = []      # Undefined/special bots
    
    # Categorize all bots
    for b in bots:
        bot_id = b.get("id")
        
        # Apply bot ID filter if specified (for testing single bot)
        if bot_id_filter and bot_id != bot_id_filter:
            continue
        
        pairs = b.get("pairs", []) or []
        category, quote, count = categorize_pairs(pairs)
        
        # Apply quote filter if specified
        if quote_filter and quote != quote_filter:
            continue
        
        b["_category"] = category
        b["_quote"] = quote
        b["_pair_count"] = count
        
        if category.startswith("Multi-"):
            multi_quote_bots.append(b)
        elif category == "Single Pair":
            single_pair_bots.append(b)
        elif category == "Mixed Quotes":
            mixed_bots.append(b)
        else:
            undefined_bots.append(b)
    
    print(f"\n📋 Bot categorization{' (filtered: ' + quote_filter + ')' if quote_filter else ''}:")
    print(f"   Multi-pair bots (will sync): {len(multi_quote_bots)}")
    print(f"   Single Pair bots: {len(single_pair_bots)}")
    print(f"   Mixed Quote bots: {len(mixed_bots)}")
    print(f"   Undefined/Special: {len(undefined_bots)}")
    
    # Fetch market pairs for each unique account
    market_pairs_by_account: Dict[int, Set[str]] = {}
    
    print(f"\n📡 Fetching market pairs for {len(bots_by_account)} exchange account(s)...")
    
    for acc_id in bots_by_account.keys():
        # Get market code for this account
        try:
            err, acc_data = p3cw_read.request(entity="accounts", action="", action_id=str(acc_id))
        except Exception:
            # Fallback: try fetching all accounts and find the one we need
            err, acc_data = p3cw_read.request(entity="accounts", action="")
        
        if err:
            print(f"   ⚠️  Could not fetch account {acc_id}: {err}")
            continue
        
        # Handle both single object and list responses
        if isinstance(acc_data, list):
            # Find the account with matching ID in the list
            acc_info = next((a for a in acc_data if a.get("id") == acc_id), None)
        else:
            acc_info = acc_data
        
        if not acc_info:
            print(f"   ⚠️  Could not find account {acc_id} in response")
            continue
        
        market_code = acc_info.get("market_code")
        if not market_code:
            print(f"   ⚠️  No market_code for account {acc_id}")
            continue
        
        pairs = fetch_market_pairs(market_code)
        market_pairs_by_account[acc_id] = pairs
        
        # Show breakdown by quote currency
        usdt_count = len([p for p in pairs if p.startswith("USDT_")])
        btc_count = len([p for p in pairs if p.startswith("BTC_")])
        print(f"      USDT pairs: {usdt_count} | BTC pairs: {btc_count}")
    
    # Process multi-quote bots (sync to all available pairs for their quote)
    updates_needed = []
    
    print(f"\n{'─' * 60}")
    print("🔍 Analyzing multi-pair bots for updates...")
    
    for b in multi_quote_bots:
        bot_id = b.get("id")
        bot_name = b.get("name", f"Bot {bot_id}")
        acc_id = b.get("account_id")
        quote = b.get("_quote")
        current_pairs = set(b.get("pairs", []))
        
        if acc_id not in market_pairs_by_account:
            print(f"   ⚠️  {bot_name}: No market data for account {acc_id}")
            continue
        
        all_market_pairs = market_pairs_by_account[acc_id]
        quote_pairs = get_pairs_for_quote(all_market_pairs, quote)
        
        # NOTE: We do NOT subtract blacklist here. User's workflow:
        # - Bots are configured with ALL active exchange pairs
        # - Global blacklist provides the actual filtering at trade time
        # This way, exclusions are managed in one place (blacklist), not per-bot.
        
        # Preserve non-ASCII pairs already on the bot (e.g. USDT_币安人生).
        # The exchange market pairs API filters these out (API rejects them in
        # update payloads if not already present), but 3Commas manages them
        # internally via USDT_ALL refresh. We pass them through untouched.
        unicode_pairs = {p for p in current_pairs if not p.isascii()}
        available_pairs = quote_pairs | unicode_pairs
        
        # Check difference
        missing_pairs = available_pairs - current_pairs
        removed_pairs = current_pairs - available_pairs
        
        if missing_pairs or removed_pairs:
            updates_needed.append({
                "bot": b,
                "current_pairs": current_pairs,
                "new_pairs": available_pairs,
                "added": missing_pairs,
                "removed": removed_pairs
            })
            
            print(f"\n   📝 {bot_name} (id: {bot_id})")
            print(f"      Quote: {quote} | Current: {len(current_pairs)} → New: {len(available_pairs)}")
            if missing_pairs:
                print(f"      ➕ Adding {len(missing_pairs)} new pairs")
                if len(missing_pairs) <= 10:
                    for p in sorted(missing_pairs):
                        print(f"         + {p}")
            if removed_pairs:
                print(f"      ➖ Removing {len(removed_pairs)} delisted/blacklisted pairs")
                if len(removed_pairs) <= 10:
                    for p in sorted(removed_pairs):
                        print(f"         - {p}")
        else:
            print(f"   ✅ {bot_name}: up to date ({len(current_pairs)} pairs)")
    
    # Check single-pair bots for inactive pairs (optional)
    inactive_warnings = []
    
    if check_all:
        print(f"\n{'─' * 60}")
        print("🔍 Checking single-pair bots for inactive pairs...")
        
        for b in single_pair_bots:
            bot_id = b.get("id")
            bot_name = b.get("name", f"Bot {bot_id}")
            acc_id = b.get("account_id")
            current_pairs = set(b.get("pairs", []))
            
            if acc_id not in market_pairs_by_account:
                continue
            
            all_market_pairs = market_pairs_by_account[acc_id]
            
            # Check for inactive pairs
            inactive = current_pairs - all_market_pairs
            blacklisted = current_pairs & blacklist
            
            if inactive or blacklisted:
                inactive_warnings.append({
                    "bot": b,
                    "inactive": inactive,
                    "blacklisted": blacklisted
                })
                
                print(f"\n   ⚠️  {bot_name} (id: {bot_id})")
                if inactive:
                    print(f"      ❌ Inactive/delisted pairs: {', '.join(sorted(inactive))}")
                if blacklisted:
                    print(f"      🚫 Blacklisted pairs: {', '.join(sorted(blacklisted))}")
    
    # Summary and apply changes
    print(f"\n{'─' * 60}")
    print("📊 SUMMARY")
    print(f"   Multi-pair bots needing update: {len(updates_needed)}")
    if check_all:
        print(f"   Single-pair bots with inactive pairs: {len(inactive_warnings)}")
    
    if not updates_needed:
        print("\n✅ All multi-pair bots are up to date!")
        return
    
    if dry_run:
        print(f"\n💤 Dry-run only; no API calls made.")
        print(f"   Run without --dry-run to update {len(updates_needed)} bot(s).")
        return
    
    # Apply updates
    print(f"\n🚀 Applying updates to {len(updates_needed)} bot(s)...")
    
    success_count = 0
    fail_count = 0
    
    for i, update in enumerate(updates_needed, 1):
        b = update["bot"]
        bot_id = str(b.get("id"))
        bot_name = b.get("name", f"Bot {bot_id}")
        new_pairs = sorted(update["new_pairs"])
        
        print(f"\n[{i}/{len(updates_needed)}] Updating: {bot_name}...", end=" ", flush=True)
        
        # Strip non-ASCII pairs before sending — 3Commas PATCH endpoint strips
        # unicode characters server-side (e.g. USDT_币安人生 → USDT_) then rejects
        # the malformed result. The diff logic above preserves them for accurate
        # reporting; we only exclude them from the actual API payload.
        api_safe_pairs = [p for p in new_pairs if p.isascii()]
        skipped_unicode = len(new_pairs) - len(api_safe_pairs)
        if skipped_unicode:
            print(f"(skipping {skipped_unicode} non-ASCII pair(s)) ", end="", flush=True)
        
        # Build minimal update payload - pairs as comma-separated string
        payload = {
            "pairs": ",".join(api_safe_pairs),
            "name": bot_name,  # Required field
            "base_order_volume": b.get("base_order_volume"),
            "safety_order_volume": b.get("safety_order_volume"),
            "martingale_volume_coefficient": b.get("martingale_volume_coefficient"),
            "martingale_step_coefficient": b.get("martingale_step_coefficient"),
            "max_safety_orders": b.get("max_safety_orders"),
            "active_safety_orders_count": b.get("active_safety_orders_count"),
            "safety_order_step_percentage": b.get("safety_order_step_percentage"),
            "take_profit_type": b.get("take_profit_type"),
            "strategy_list": b.get("strategy_list", []),
        }
        
        # Handle take_profit vs take_profit_steps (newer multi-step TP)
        # API seems to require take_profit field to always be present
        take_profit_steps = b.get("take_profit_steps")
        take_profit = b.get("take_profit")
        
        if take_profit_steps and len(take_profit_steps) > 0:
            # Bot uses multi-step take profit
            # Clean up steps - remove 'id' field as API doesn't want it on update
            cleaned_steps = []
            for step in take_profit_steps:
                cleaned_step = {
                    "amount_percentage": step.get("amount_percentage"),
                    "profit_percentage": step.get("profit_percentage")
                }
                cleaned_steps.append(cleaned_step)
            payload["take_profit_steps"] = cleaned_steps
            # API still requires take_profit field even with steps
            payload["take_profit"] = take_profit if take_profit is not None else "0"
        elif take_profit is not None:
            # Bot uses simple take profit
            payload["take_profit"] = take_profit
        else:
            # Fallback - set a default take profit
            payload["take_profit"] = "1.0"
        
        # Remove None values
        payload = {k: v for k, v in payload.items() if v is not None}
        
        ok, msg = _update_bot(bot_id, payload)
        
        # If failed due to base_order_volume too big, retry with smaller values
        if not ok and "base_order_volume" in str(msg).lower() and "too big" in str(msg).lower():
            print(f"⚠️ order size issue, retrying with reduced volume...", end=" ", flush=True)
            payload["base_order_volume"] = "50.0"
            payload["safety_order_volume"] = "100.0"
            ok, msg = _update_bot(bot_id, payload)
            if ok:
                success_count += 1
                print(f"✅ updated to {len(api_safe_pairs)} pairs (reduced order volume)")
            else:
                fail_count += 1
                print(f"❌ {msg}")
        elif ok:
            success_count += 1
            print(f"✅ updated to {len(api_safe_pairs)} pairs")
        else:
            fail_count += 1
            print(f"❌ {msg}")
        
        time.sleep(WRITE_THROTTLE_SEC)
    
    print(f"\n{'─' * 50}")
    print(f"🏁 Pairs sync complete!")
    print(f"   ✅ Successful: {success_count}")
    print(f"   ❌ Failed: {fail_count}")
    print(f"   📊 Total: {len(updates_needed)}")

# ────────────────────────────────
# History Dump (NEW in v3.15, made resumable in v3.16)
# ────────────────────────────────

def is_retryable_read_error(err_msg: Optional[str]) -> bool:
    """
    Broader retry check for read-side pagination loops.

    rate_limit_like() only covers access_denied/429/'too many'. Deal-history
    pagination also hits transient *network* failures (DNS blips, dropped
    connections, gateway timeouts) that have nothing to do with 3Commas rate
    limits but should still be retried rather than treated as fatal.
    """
    if not err_msg:
        return False
    m = str(err_msg).lower()
    network_signals = (
        "timeout", "timed out", "max retries exceeded", "failed to resolve",
        "nameresolutionerror", "connection aborted", "connection reset",
        "econnreset", "remote end closed", "connectionerror",
        "getaddrinfo failed", "temporary failure in name resolution",
        "network is unreachable", "502", "503", "504", "524",
    )
    return rate_limit_like(m) or any(x in m for x in network_signals)


def _read_api(entity: str, action: str, payload: Optional[dict] = None,
              action_id: Optional[str] = None) -> Tuple[Optional[str], any]:
    """Wrapper for read API calls with consistent error handling.

    Handles py3cw KeyError when an action isn't in its URL mapping by
    falling back to a raw signed HTTP request (py3cw doesn't have every
    ver1 endpoint registered, e.g. stats_by_date, deals_stats).
    """
    kwargs = {"entity": entity, "action": action}
    if payload:
        kwargs["payload"] = payload
    if action_id:
        kwargs["action_id"] = action_id
    try:
        err, data = p3cw_read.request(**kwargs)
        return err, data
    except KeyError:
        return _read_api_raw(entity, action, payload=payload, action_id=action_id)
    except Exception as e:
        return str(e), None


def _read_api_raw(entity: str, action: str, payload: Optional[dict] = None,
                  action_id: Optional[str] = None) -> Tuple[Optional[str], any]:
    """Raw HMAC-signed GET request for endpoints py3cw doesn't have mapped.

    The signature must cover the EXACT path + query string that is sent —
    build the URL manually rather than letting requests re-encode params,
    or the signature and the wire request will diverge (signature_invalid).
    """
    import requests, hmac, hashlib as _hashlib
    from urllib.parse import urlencode

    base_url = "https://api.3commas.io"
    path = f"/public/api/ver1/{entity}/{action_id}/{action}" if action_id \
        else f"/public/api/ver1/{entity}/{action}"

    if payload:
        qs = urlencode(payload)
        sign_string = f"{path}?{qs}"
        url = f"{base_url}{sign_string}"
    else:
        sign_string = path
        url = f"{base_url}{path}"

    sig = hmac.new(READ_SECRET.encode("utf-8"), sign_string.encode("utf-8"),
                    _hashlib.sha256).hexdigest()
    headers = {"APIKEY": READ_KEY, "Signature": sig}

    try:
        resp = requests.get(url, headers=headers, timeout=60)
        if resp.status_code == 200:
            return None, resp.json()
        return f"HTTP {resp.status_code}: {resp.text[:200]}", None
    except Exception as e:
        return str(e), None


def fetch_fleet_stats() -> dict:
    """GET /ver1/bots/stats — fleet-wide aggregated stats."""
    err, data = _read_api("bots", "stats")
    if err:
        print(f"  ⚠️  Fleet stats failed: {err}")
        return {"error": str(err)}
    return data if data else {}


def fetch_fleet_stats_by_date(date: Optional[str] = None,
                              bot_id: Optional[int] = None) -> dict:
    """GET /ver1/bots/stats_by_date — fleet stats for a specific date.

    Args:
        date: ISO 8601 date string (e.g. '2026-08-11T00:00:00.000Z').
              Defaults to today if not specified.
        bot_id: Optional bot ID to filter stats to one bot.
    """
    if not date:
        date = datetime.now(UTC).strftime("%Y-%m-%dT00:00:00.000Z")
    payload = {"date": date}
    if bot_id:
        payload["bot_id"] = bot_id
    err, data = _read_api("bots", "stats_by_date", payload=payload)
    if err:
        print(f"  ⚠️  Fleet stats by date failed: {err}")
        return {"error": str(err)}
    return data if data else {}


def fetch_bot_deals_stats(bot_id: int) -> dict:
    """GET /ver1/bots/:bot_id/deals_stats — aggregated deal stats for one bot."""
    err, data = _read_api("bots", "deals_stats", action_id=str(bot_id))
    if err:
        return {"bot_id": bot_id, "error": str(err)}
    return data if data else {}


def fetch_bot_profit_by_day(bot_id: int) -> list:
    """GET /ver1/bots/:bot_id/profit_by_day — daily profit data for one bot."""
    err, data = _read_api("bots", "profit_by_day", action_id=str(bot_id))
    if err:
        return [{"bot_id": bot_id, "error": str(err)}]
    return data if isinstance(data, list) else []


def _iter_jsonl(path: Path):
    """Stream a JSON Lines file, yielding one parsed dict per line."""
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def _iter_jsonl_ids(path: Path):
    """Stream a JSON Lines deals file, yielding only each record's 'id'.

    Used to rebuild the de-dup set on --resume-deals without ever loading
    the full deal objects into memory — for a multi-million-deal dump the
    IDs alone are a tiny fraction of the size of the full records.
    """
    if not path.exists():
        return
    for d in _iter_jsonl(path):
        yield d.get("id")


def fetch_and_stream_deals(deals_jsonl_path: Path, bot_id: Optional[int] = None,
                           scope: str = "all", start_cursor: Optional[str] = None,
                           seen_ids: Optional[Set] = None, append: bool = False
                           ) -> Tuple[int, bool, Optional[str]]:
    """
    GET /ver1/deals — cursor-paginated fetch of all deals, STREAMED directly
    to a JSON Lines file (one compact JSON object per line) as each page
    arrives, instead of accumulated into a Python list.

    A large fleet's deal history can run into the millions of records.
    Holding them all in a list and then json.dumps()-ing the whole thing at
    the end builds two or three full copies of the data in memory at once
    — the list of dicts, the pretty-printed JSON string, and the UTF-8
    encode buffer during write — and reliably throws MemoryError well
    before the raw data size alone would justify it. Streaming never holds
    more than one page (plus a set of seen IDs) in memory at a time, and
    means an interruption leaves everything fetched so far safely on disk
    instead of losing the whole run.

    Uses the 'to' date parameter as a cursor (not offset) to avoid the
    large-offset timeouts 3Commas throws past ~150k rows. Each page is
    retried with backoff on rate-limit AND transient network errors
    (DNS blips, dropped connections) — a single unlucky HTTP call no
    longer silently truncates the whole dump.

    Args:
        deals_jsonl_path: File to stream deals into, one JSON object/line
        bot_id: If set, only fetch deals for this bot
        scope: Deal scope filter (all, active, finished, completed, ...)
        start_cursor: Resume point — only fetch deals created before this
                      ISO date. Pass the 'resume_cursor' from a prior
                      partial dump to continue where it left off.
        seen_ids: Deal IDs already present in deals_jsonl_path (from a
                  prior partial dump) — used to de-duplicate at the resume
                  boundary.
        append: If True, open deals_jsonl_path in append mode instead of
                truncating it (i.e. this is a --resume-deals continuation).

    Returns:
        (new_deal_count, complete, resume_cursor)
        complete=True  → reached the end of the dataset, resume_cursor is None
        complete=False → retries exhausted on a page; resume_cursor marks
                         where to pick up with a future --resume-deals run
    """
    seen: Set = set(seen_ids) if seen_ids else set()
    cursor_date = start_cursor
    complete = False
    new_count = 0

    mode = "a" if append else "w"
    with deals_jsonl_path.open(mode, encoding="utf-8") as f:
        while True:
            payload = {
                "limit": DEALS_PAGE_SIZE,
                "offset": 0,                 # always 0 — cursor_date handles paging
                "order": "created_at",
                "order_direction": "desc",
            }
            if bot_id:
                payload["bot_id"] = bot_id
            if scope and scope != "all":
                payload["scope"] = scope
            if cursor_date:
                payload["to"] = cursor_date

            # ── Per-page retry loop: rate-limit AND transient network errors ──
            page_err, data = None, None
            retry_delay = DEALS_RETRY_BASE_SEC
            for attempt in range(DEALS_MAX_PAGE_RETRIES):
                page_err, data = _read_api("deals", "", payload=payload)
                if not page_err:
                    break
                if not is_retryable_read_error(page_err):
                    break  # non-retryable — stop trying this page
                print(f"\n  ⚠️  Deals page failed (attempt {attempt+1}/{DEALS_MAX_PAGE_RETRIES}, "
                      f"cursor={cursor_date}): {page_err}")
                print(f"  ⏳ Waiting {retry_delay}s before retry...")
                time.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, DEALS_RETRY_MAX_SEC)

            if page_err:
                print(f"\n  ❌ Deals page permanently failed at cursor={cursor_date}: {page_err}")
                print(f"  💾 {new_count} new deal(s) written this run. Resume point saved.")
                complete = False
                break  # cursor_date is the resume point — this page was never fetched

            if not data:
                complete = True  # empty page = genuinely reached the end
                cursor_date = None
                break

            for d in data:
                did = d.get("id")
                if did in seen:
                    continue
                seen.add(did)
                f.write(json.dumps(d, separators=(",", ":")) + "\n")
                new_count += 1

            f.flush()
            print(f"  📥 Fetched {new_count} new deals so far...", end="\r", flush=True)

            if len(data) < DEALS_PAGE_SIZE:
                complete = True
                cursor_date = None
                break  # last page — fewer results than requested

            oldest_created = min((d.get("created_at", "") for d in data if d.get("created_at")), default=None)
            if not oldest_created:
                complete = True
                cursor_date = None
                break
            if oldest_created == cursor_date:
                # Many deals share the same timestamp — nudge back 1s to avoid a stall
                try:
                    dt = datetime.fromisoformat(oldest_created.replace("Z", "+00:00"))
                    dt -= timedelta(seconds=1)
                    cursor_date = dt.isoformat(timespec="seconds").replace("+00:00", "Z")
                except Exception:
                    complete = True
                    cursor_date = None
                    break
            else:
                cursor_date = oldest_created

            time.sleep(READ_THROTTLE_SEC)

    print(f"  📥 Fetched {new_count} new deals total.        ")
    return new_count, complete, cursor_date


def fetch_deal_trades(deal_id: int) -> list:
    """GET /ver1/deals/:deal_id/market_orders — individual order fills for a deal."""
    err, data = _read_api("deals", "market_orders", action_id=str(deal_id))
    if err:
        return [{"deal_id": deal_id, "error": str(err)}]
    return data if isinstance(data, list) else []


def _write_deals_meta(dump_dir: Path, ts: str, total_deals: int, complete: bool,
                      resume_cursor: Optional[str], scope_label: str) -> Path:
    """Write the small deals_meta.json sidecar — status and counts only.

    The deal records themselves live in deals_all.jsonl (streamed, one per
    line) rather than embedded here — keeping this file small means it's
    always safe to json.dumps() normally, no matter how large the dump.
    """
    meta_file = dump_dir / "deals_meta.json"
    write_json(meta_file, {
        "version": FULL_VERSION,
        "timestamp": ts,
        "total_deals": total_deals,
        "scope": scope_label,
        "complete": complete,
        "resume_cursor": resume_cursor,
        "deals_file": "deals_all.jsonl",
    })
    return meta_file


def _write_deals_csv(dump_dir: Path) -> Optional[Path]:
    """Stream deals_all.jsonl → deals_summary.csv, one row at a time.

    Never builds the full rows list in memory first — for a multi-million
    row dump that would reintroduce the exact memory problem streaming the
    JSONL was meant to avoid.
    """
    jsonl_path = dump_dir / "deals_all.jsonl"
    if not jsonl_path.exists():
        return None

    csv_headers = [
        "deal_id", "bot_id", "bot_name", "pair", "status", "strategy",
        "created_at", "closed_at", "final_profit", "final_profit_percentage",
        "usd_final_profit", "bought_volume", "sold_volume",
        "bought_amount", "sold_amount", "bought_average_price", "sold_average_price",
        "base_order_volume", "safety_order_volume",
        "completed_safety_orders_count", "max_safety_orders",
        "take_profit", "take_profit_type",
        "stop_loss_percentage", "error_message", "note"
    ]

    def rows():
        for d in _iter_jsonl(jsonl_path):
            yield [
                d.get("id"), d.get("bot_id"), d.get("bot_name"), d.get("pair"), d.get("status"),
                d.get("strategy"), d.get("created_at"), d.get("closed_at"), d.get("final_profit"),
                d.get("final_profit_percentage"), d.get("usd_final_profit"), d.get("bought_volume"),
                d.get("sold_volume"), d.get("bought_amount"), d.get("sold_amount"),
                d.get("bought_average_price"), d.get("sold_average_price"), d.get("base_order_volume"),
                d.get("safety_order_volume"), d.get("completed_safety_orders_count"),
                d.get("max_safety_orders"), d.get("take_profit"), d.get("take_profit_type"),
                d.get("stop_loss_percentage"), d.get("error_message"), d.get("note"),
            ]

    csv_path = dump_dir / "deals_summary.csv"
    write_csv_streaming(csv_path, csv_headers, rows())
    return csv_path


def dump_history(dry_run: bool = True, bot_id_filter: Optional[int] = None):
    """
    Full history extraction — no data left behind.

    Dumps all bot stats, profit data, and deal history to JSON files
    under logs/history/<timestamp>/. If the deals layer is interrupted
    by a persistent network failure, the dump is saved as PARTIAL with
    a resume_cursor — pick it back up with --resume-deals <dump-dir> instead
    of re-running the whole thing from scratch.
    """
    ts = utcstamp_iso()
    dump_dir = HISTORY_DIR / safe_ts(ts)

    print("═" * 60)
    print("📦 3COMMAS HISTORY DUMP — No Data Left Behind")
    print(f"   {FULL_VERSION}")
    print("═" * 60)

    print("\n🔄 Fetching bot list...")
    bots = fetch_all_bots()
    bot_ids = [b.get("id") for b in bots if b.get("id")]

    if bot_id_filter:
        bot_ids = [bid for bid in bot_ids if bid == bot_id_filter]
        bots = [b for b in bots if b.get("id") == bot_id_filter]
        if not bot_ids:
            print(f"  ❌ Bot ID {bot_id_filter} not found in fleet.")
            return

    enabled_count = sum(1 for b in bots if b.get("is_enabled"))
    print(f"  📊 Fleet: {len(bots)} bots ({enabled_count} enabled)")
    print(f"  🎯 Scope: {'Bot ' + str(bot_id_filter) + ' only' if bot_id_filter else 'ALL bots'}")

    layer1_calls = 0 if bot_id_filter else 2
    layer2_calls = len(bot_ids) * 2
    eta_minutes = (layer1_calls + layer2_calls) * READ_THROTTLE_SEC / 60

    print(f"\n📋 DUMP PLAN:")
    if not bot_id_filter:
        print(f"  Layer 1 — Fleet stats:       2 API calls")
    print(f"  Layer 2 — Per-bot stats:     {layer2_calls} API calls ({len(bot_ids)} bots × 2)")
    print(f"  Layer 3 — All deals:         unknown (paginated, max 1000/page)")
    print(f"  Estimated time (L1+L2):      ~{eta_minutes:.0f} minutes")
    print(f"  Output directory:            {dump_dir}/")

    if dry_run:
        print(f"\n💤 Dry-run only. No API calls made.")
        print(f"   Run without --dry-run to execute the dump.")
        if not bot_id_filter:
            print(f"   Tip: test with --bot-id <id> first to verify output format.")
        return

    dump_dir.mkdir(parents=True, exist_ok=True)

    # ── Layer 1: Fleet-wide stats ──
    if not bot_id_filter:
        print(f"\n{'─' * 60}")
        print("📊 Layer 1/3 — Fleet-wide stats...")
        print("  Fetching fleet stats...")
        write_json(dump_dir / "fleet_stats.json",
                   {"version": FULL_VERSION, "timestamp": ts, "data": fetch_fleet_stats()})
        time.sleep(READ_THROTTLE_SEC)
        print("  Fetching fleet stats by date...")
        write_json(dump_dir / "fleet_stats_by_date.json",
                   {"version": FULL_VERSION, "timestamp": ts, "data": fetch_fleet_stats_by_date()})
        time.sleep(READ_THROTTLE_SEC)
        print("  ✅ Fleet stats saved")

    # ── Layer 2: Per-bot stats ──
    print(f"\n{'─' * 60}")
    print(f"📊 Layer 2/3 — Per-bot stats ({len(bot_ids)} bots)...")
    bot_stats_dir = dump_dir / "bot_stats"; bot_stats_dir.mkdir(exist_ok=True)
    bot_stats_success, bot_stats_fail = 0, 0

    for i, bot_id in enumerate(bot_ids, 1):
        bot_name = next((b.get("name", f"Bot {bot_id}") for b in bots if b.get("id") == bot_id), f"Bot {bot_id}")
        if i % 50 == 0 or i == len(bot_ids) or i == 1:
            print(f"  [{i}/{len(bot_ids)}] Processing: {bot_name[:50]}...")
        try:
            deals_stats = fetch_bot_deals_stats(bot_id); time.sleep(READ_THROTTLE_SEC)
            profit_by_day = fetch_bot_profit_by_day(bot_id); time.sleep(READ_THROTTLE_SEC)
            write_json(bot_stats_dir / f"bot_{bot_id}.json", {
                "version": FULL_VERSION, "bot_id": bot_id, "bot_name": bot_name, "timestamp": ts,
                "deals_stats": deals_stats, "profit_by_day": profit_by_day
            })
            bot_stats_success += 1
        except Exception as e:
            bot_stats_fail += 1
            print(f"  ⚠️  Bot {bot_id} ({bot_name}): {e}")

    print(f"  ✅ Bot stats: {bot_stats_success} saved, {bot_stats_fail} failed")

    # ── Layer 3: All deals ──
    print(f"\n{'─' * 60}")
    print(f"📊 Layer 3/3 — Deal history...")
    scope_label = f"bot_{bot_id_filter}" if bot_id_filter else "all_bots"
    deals_jsonl_path = dump_dir / "deals_all.jsonl"
    if bot_id_filter:
        print(f"  Fetching deals for bot {bot_id_filter}...")
    else:
        print(f"  Fetching ALL deals across fleet (this may take a while)...")
    total_deals, complete, resume_cursor = fetch_and_stream_deals(
        deals_jsonl_path, bot_id=bot_id_filter
    )

    _write_deals_meta(dump_dir, ts, total_deals, complete, resume_cursor, scope_label)
    csv_path = _write_deals_csv(dump_dir)
    if csv_path:
        print(f"  ✅ Deals CSV summary: {csv_path}")

    print(f"\n{'═' * 60}")
    if complete:
        print(f"🏁 HISTORY DUMP COMPLETE")
    else:
        print(f"⚠️  HISTORY DUMP PARTIAL — network interrupted the deals fetch")
        print(f"   Resume with: python bot_state_logger.py --resume-deals \"{dump_dir}\"")
    print(f"  📅 Timestamp:     {ts}")
    print(f"  📁 Output:        {dump_dir}/")
    if not bot_id_filter:
        print(f"  📊 Fleet stats:   fleet_stats.json, fleet_stats_by_date.json")
    print(f"  📊 Bot stats:     {bot_stats_success} bots → bot_stats/")
    print(f"  📊 Deals:         {total_deals} deals → deals_all.jsonl + deals_summary.csv"
          f"{'' if complete else '  [PARTIAL]'}")
    print(f"{'═' * 60}")


def resume_deal_dump(resume_target: Path):
    """
    Continue an interrupted --dump-history deals fetch from its saved
    resume_cursor, instead of re-running Layers 1+2 and re-fetching every
    deal already collected.

    resume_target can be the dump directory itself, or the deals_meta.json
    file inside it — either resolves to the same place. Existing deal IDs
    are streamed from deals_all.jsonl (never loaded as a full list), so
    resuming a multi-million-deal dump stays memory-safe too — new deals
    are appended to the same file rather than merged in memory and
    rewritten.
    """
    dump_dir = resume_target if resume_target.is_dir() else resume_target.parent
    meta_path = dump_dir / "deals_meta.json"
    jsonl_path = dump_dir / "deals_all.jsonl"

    # Pre-v3.17 dumps wrote one big deals_all.json blob instead of
    # streaming. That format is exactly what caused the MemoryError this
    # fix addresses — don't try to resume it the same way.
    legacy_path = dump_dir / "deals_all.json"
    if not meta_path.exists() and legacy_path.exists():
        raise SystemExit(
            f"❌ {legacy_path.name} is from an older version that wrote one big JSON\n"
            f"   file instead of streaming — not safe to resume at fleet scale. Re-run\n"
            f"   --dump-history from scratch with this version; it streams to disk as it\n"
            f"   goes, so a future interruption won't lose the whole run again."
        )

    if not meta_path.exists():
        raise SystemExit(f"❌ No deals_meta.json found in: {dump_dir}")

    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    resume_cursor = meta.get("resume_cursor")
    scope_label = meta.get("scope", "all_bots")
    was_complete = meta.get("complete", False)
    prior_total = meta.get("total_deals", 0)

    if was_complete or not resume_cursor:
        print(f"✅ {meta_path.name} is already marked complete — nothing to resume.")
        return

    bot_id_filter = None
    if scope_label.startswith("bot_"):
        try:
            bot_id_filter = int(scope_label.split("_", 1)[1])
        except ValueError:
            bot_id_filter = None

    print("═" * 60)
    print("📦 3COMMAS HISTORY DUMP — RESUME")
    print(f"   {FULL_VERSION}")
    print("═" * 60)
    print(f"  📂 Resuming:          {dump_dir}")
    print(f"  📊 Already collected: {prior_total} deals")
    print(f"  🔖 Resume cursor:     {resume_cursor}")
    print(f"  🎯 Scope:             {scope_label}")
    print(f"  🔍 Indexing existing deal IDs (streamed — not loaded into memory)...")

    seen_ids = set(_iter_jsonl_ids(jsonl_path))
    print(f"  ✅ {len(seen_ids)} existing IDs indexed")

    ts = utcstamp_iso()
    new_count, complete, new_resume_cursor = fetch_and_stream_deals(
        jsonl_path, bot_id=bot_id_filter, start_cursor=resume_cursor,
        seen_ids=seen_ids, append=True
    )

    total_deals = prior_total + new_count
    _write_deals_meta(dump_dir, ts, total_deals, complete, new_resume_cursor, scope_label)
    csv_path = _write_deals_csv(dump_dir)
    if csv_path:
        print(f"  ✅ Deals CSV summary: {csv_path}")

    print(f"\n{'═' * 60}")
    if complete:
        print(f"🏁 RESUME COMPLETE — {total_deals} total deals ({new_count} new)")
    else:
        print(f"⚠️  STILL PARTIAL — {total_deals} deals collected ({new_count} new this run)")
        print(f"   Resume again with: python bot_state_logger.py --resume-deals \"{dump_dir}\"")
    print(f"{'═' * 60}")


# ────────────────────────────────
# CLI entry
# ────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description=f"3Commas snapshot/restore/blacklist/zombie-revive/pairs-sync/history-dump tool ({FULL_VERSION})",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python bot_state_logger.py                              # Take snapshot
  python bot_state_logger.py --restore --dry-run          # Preview restore
  python bot_state_logger.py --restore                    # Apply restore
  python bot_state_logger.py --revive-zombies --dry-run   # Preview zombie revival
  python bot_state_logger.py --revive-zombies             # Revive enabled bots from snapshot
  python bot_state_logger.py --revive-zombies --all       # Revive ALL currently enabled bots
  python bot_state_logger.py --sync-pairs --dry-run       # Preview pairs sync
  python bot_state_logger.py --sync-pairs                 # Sync All-USDT/BTC bots to current pairs
  python bot_state_logger.py --sync-pairs --quote USDT    # Sync only USDT quote bots
  python bot_state_logger.py --sync-pairs --quote BTC     # Sync only BTC quote bots
  python bot_state_logger.py --sync-pairs --check-all     # Also check single/subset bots
  python bot_state_logger.py --dump-history --dry-run     # Preview history dump scope
  python bot_state_logger.py --dump-history               # Full deal history extraction
  python bot_state_logger.py --dump-history --bot-id 123  # Dump history for one bot only
  python bot_state_logger.py --resume-deals <dir>         # Continue an interrupted deals dump
  python bot_state_logger.py --version                    # Show version / build history
        """
    )
    parser.add_argument("--restore", nargs="?", const=str(SNAPSHOT_FILE_DEFAULT), 
                        help="Restore enabled/disabled state across the fleet from the most recent snapshot (undo /stop_all_long_bots, /stop_all_short_bots)")
    parser.add_argument("--dry-run", action="store_true", 
                        help="Show actions without applying (preview mode)")
    parser.add_argument("--revive-zombies", nargs="?", const=str(SNAPSHOT_FILE_DEFAULT),
                        help="Revive stuck bots by cycling DISABLE→ENABLE")
    parser.add_argument("--all", action="store_true",
                        help="With --revive-zombies: revive ALL currently enabled bots")
    parser.add_argument("--sync-pairs", action="store_true",
                        help="Sync bot pairs with current exchange market pairs")
    parser.add_argument("--quote", type=str, metavar="CURRENCY",
                        help="With --sync-pairs: only sync bots with this quote (e.g., USDT, BTC)")
    parser.add_argument("--bot-id", type=int, metavar="ID",
                        help="With --sync-pairs: only sync this specific bot ID (for testing)")
    parser.add_argument("--check-all", action="store_true",
                        help="With --sync-pairs: also check single/subset bots for inactive pairs")
    parser.add_argument("--dump-history", action="store_true",
                        help="Dump full deal history, bot stats, and profit data to JSON")
    parser.add_argument("--resume-deals", type=str, metavar="DIR",
                        help="Continue an interrupted --dump-history deals fetch (pass the history/<timestamp> dump directory)")
    parser.add_argument("--version", action="store_true",
                        help="Show version and build info then exit")
    
    args = parser.parse_args()
    
    # Always print version on startup
    print(f"🔧 {FULL_VERSION}")
    
    if args.version:
        if _BUILD_META_FILE.exists():
            try:
                meta = json.loads(_BUILD_META_FILE.read_text(encoding="utf-8"))
                print(f"   Build file: {_BUILD_META_FILE}")
                print(f"   Source hash: {meta.get('hash', 'unknown')[:16]}...")
                history = meta.get("history", [])
                if history:
                    print(f"   Build history ({len(history)} builds):")
                    for h in history[-10:]:
                        print(f"     build {h['build']:>4}  │  {h['version']}  │  {h['timestamp']}  │  {h['hash']}")
            except Exception:
                pass
        return
    
    if args.resume_deals:
        resume_deal_dump(Path(args.resume_deals))
        return
    
    if args.dump_history:
        dump_history(dry_run=args.dry_run, bot_id_filter=args.bot_id)
        return
    
    if args.sync_pairs:
        sync_pairs(dry_run=args.dry_run, quote_filter=args.quote, check_all=args.check_all, bot_id_filter=args.bot_id)
        return
    
    if args.revive_zombies: 
        revive_zombie_bots(Path(args.revive_zombies), dry_run=args.dry_run, revive_all=args.all)
        return
    
    if args.restore: 
        restore_state(Path(args.restore), dry_run=args.dry_run)
        return
    
    # Default action: take a snapshot
    snapshot_state()

if __name__ == "__main__":
    main()
