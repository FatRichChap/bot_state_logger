# bot_state_logger.py

A free, open Python CLI tool for backing up your **3Commas** DCA bot fleet —
configurations, blacklist, and full deal-level trading history.

> **IMPORTANT — 3Commas v1 is shutting down on 11 September 2026** and merging
> into a new v2 platform. 3Commas has confirmed that strategies and bot
> settings **do not migrate automatically** — and once v1 is deactivated,
> your configurations and years of deal history may be gone for good.
> If you haven't exported your data yet, do it before the cutover.

Not affiliated with or endorsed by 3Commas — an independent community tool
built against their public API.

---

## The real power: no data left behind

Every API call this tool makes writes to a local file. A full run leaves you
with a **complete offline mirror of your entire bot landscape**: every bot's
exact configuration, every setting, and every historical deal it ever
placed — sitting on your own disk, independent of 3Commas, ready even after
v1 goes dark.

## What it does

| Feature | Description |
|---|---|
| **Snapshot** *(default action)* | Captures every bot's full configuration — pairs, order sizing, safety orders, take-profit, strategy conditions — plus the global pair blacklist, to a timestamped JSON + CSV backup. |
| **History Dump** — *the urgent one* | Extracts your complete deal-level trading history: every deal, every fill, per-bot stats and daily profit, across the whole fleet. Cursor-paginated and **resumable**, so a dropped connection never loses progress. |
| **Restore** | Restores the previous **DCA bot enabled/disabled state** across the entire bot landscape, from your most recent backup by default — built for undoing a bulk stop like 3Commas' `/stop_all_long_bots` or `/stop_all_short_bots` commands. Also tops up the blacklist. Supports `--dry-run`. *(State only — doesn't touch bot configuration/strategy, and can't recreate a deleted bot.)* |
| **Zombie Revive** | Cycles stalled bots (disable → pause → enable) to force 3Commas to re-evaluate conditions and resume trading after a stuck deal or market event. |
| **Pairs Sync** | Keeps multi-pair bots aligned with live exchange market data as pairs get listed or delisted, so bots don't quietly trade against a stale pair list. |

## Requirements

- Python 3.10+
- A 3Commas API key — a **read-only** key is enough for Snapshot + History
  Dump. Add a **write** key only if you plan to use Restore / Zombie Revive
  / Pairs Sync.

## Installation

```bash
git clone https://github.com/FatRichCunt/bot_state_logger.git
cd bot_state_logger
pip install -r requirements.txt

# Set up your API keys
cp .env.example .env
# then edit .env and fill in your THREECOMMAS_API_KEY_READ / SECRET_READ
# (and _WRITE keys, if you need write operations)
```

Generate API keys at **3Commas → Profile → API** — for backup/history-only
use, create a key with read-only permissions and leave the write key blank.

## Quick start

```bash
# Back up all bot configs
python bot_state_logger.py

# Extract full deal history — do this first, it's the urgent one
python bot_state_logger.py --dump-history

# If a dump gets interrupted (network blip), continue it — no re-fetching
python bot_state_logger.py --resume-deals <path-to-deals_all.json>

# Preview a restore before applying it
python bot_state_logger.py --restore --dry-run

# Preview a pairs sync, scoped to USDT bots only
python bot_state_logger.py --sync-pairs --dry-run --quote USDT

# Show version / build info
python bot_state_logger.py --version
```

Run `python bot_state_logger.py --help` for the full command reference.

## Output

Everything is written locally under `./logs/` — nothing leaves your
machine:

```
logs/
├── latest_state.json              # most recent snapshot (overwritten each run)
├── bot_state_log_<timestamp>.json # dated snapshot history
├── bot_state_log_<timestamp>.csv  # same snapshot, CSV form
└── history/
    └── <timestamp>/
        ├── fleet_stats.json
        ├── fleet_stats_by_date.json
        ├── bot_stats/
        │   └── bot_<id>.json      # per-bot deal stats + profit-by-day
        ├── deals_all.json         # every deal, full detail
        └── deals_summary.csv      # flattened deal history for spreadsheets
```

## Safety

- **Dual API keys** — read operations use a read-only key; write operations
  (`--restore`, `--revive-zombies`, `--sync-pairs`) use a separate write key.
  Keeping them separate limits the blast radius if one key is ever exposed.
- **`--dry-run` everywhere** — every write-capable feature supports
  `--dry-run` to preview exactly what would change before anything is
  applied.
- **Local only** — reads and writes go straight between your machine and the
  official 3Commas API. No third-party service sees your data.
- **Resumable history dumps** — if `--dump-history` is interrupted by a
  network blip, it's saved as partial with a resume point instead of
  silently truncating. Pick it back up with `--resume-deals` rather than
  starting over.

## Contributing

Issues and pull requests welcome — this was built to help one 3Commas user
through the v1 shutdown and is shared in case it helps others in the same
situation. If you hit an API quirk or edge case on your own fleet, an issue
with the error message and (redacted) context is the fastest way to get it
fixed.

## Author

Built by [FatRichCunt](https://github.com/FatRichCunt).

## License

[MIT](LICENSE)
