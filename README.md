# Trading-

One repository, three independent bots. Download or clone the full `main` branch. No generated bundle or separate user distribution.

```text
arbitrage/
  main.py
  config.py
  requirements.txt
  intra_market/       # working scanner: strategy, calculator, validator, WS and history
  combinatorial/      # empty
  multi_outcome/      # empty
  core/
  output/
  tests/
market_maker/
  main.py
  config.py
  requirements.txt
  core/
  output/
  tests/
late_entry/
  main.py
  config.py
  requirements.txt
  core/
  output/
  tests/
```

## Run

From the repository root:

```bash
python -m pip install -r arbitrage/requirements.txt
python arbitrage/main.py
```

Results: `arbitrage/output/arbitrage.txt`. Edit `arbitrage/config.py` for thresholds and runtime settings. The scanner is read-only, with no automatic orders. Liquidity and 24-hour volume must each exceed $10,000. Initial HTTP warmup is provisional; subsequent books come from WebSocket. Strict 200 ms receipt TTL and pair skew; 300 ms source age. Synchronize the local clock. Default continuous event-driven mode; `--step` for Enter-gated operation; `--once` for a finite snapshot. Historical and live reports do not guarantee simultaneous execution.

The other two bots are placeholders: `python market_maker/main.py` and `python late_entry/main.py` report that their strategies are not implemented and exit. They have independent config, requirements, output and test folders.

## Tests

```bash
cd arbitrage
python -m unittest discover -s tests -p 'test_*.py'
```

Existing local data in an older Polymarket/output folder is not automatically moved or deleted by the new bot; copy any historical data you need separately. Generated files under each output folder are ignored by Git.

Gamma discovery uses the documented `/markets/keyset` server filters: open state, minimum liquidity and cumulative volume, all market end dates (no date restriction), no tags, and up to 100 records per page. The local 24-hour volume and tradability checks remain authoritative. No full event or closed-market scans; event membership covers selected markets only, including undated markets when returned by the API. Terminal and diagnostics report page count, raw rows and elapsed time (page count excludes retries).

Virtual research is separate from strict WS signals. HTTP seeds and last-known WS books feed a per-market top-of-book Buy + Merge / Split + Sell gross-profit simulation. Pair coverage and simulation p95 are shown independently of strict fresh-pair checks. Lifetime is measured using local monotonic observation times for negative-to-positive-to-negative WS-cached episodes, not exchange-side execution; provisional episodes, unknown starts and disconnects are censored. Recent completed observations and summaries are saved to `arbitrage/output/_technical/opportunity_lifetime.json`. No live orders.
