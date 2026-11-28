# Polymarket — event-driven intra-market arbitrage

```bash
python -m pip install -r requirements.txt
python main.py
```

Read-only scanner; no orders. Gamma metadata filter: liquidity > $10,000 AND volume24hr > $10,000, same local-day coverage as before. Up to 10 parallel WS connections, 800 tokens per connection, pairs stay together. One HTTP POST /books startup warmup (100 tokens per batch, 4 workers). Seed depth is provisional until a complete WS book arrives; never counted as a fresh signal. All subsequent order book updates via WS. TTL 200 ms, receipt skew 200 ms, source age 300 ms. Local clock must be synchronized.

Default: continuous tick-driven evaluation, no Enter or periodic order-book sweep. Catalog refresh every 180 s (or --interval); only changed subscription membership triggers reconnect. --step retains manual Enter gating; --once makes a finite CI snapshot. --live-limit max 8000 for finite runs. Terminal separately shows warmup coverage, WS initial snapshots, ticks and pair processing p95. output/arbitrage.txt contains live snapshot, not execution guarantee.

Run tests: PYTHONPATH=dev/Polymarket python -m unittest discover -s tests/Polymarket -p 'test_*.py'

## Development layout

```text
dev/Polymarket/
  main.py
  core/
  arbitrage/
    intra_market/       # implemented
    combinatorial/      # empty placeholder
    multi_outcome/      # empty placeholder
  market_maker/         # empty placeholder
  late_entry/           # empty placeholder
```

The empty strategy directories contain only a .gitkeep marker. Shared utilities remain in core. Run `python dev/build_polymarket.py` after source changes; the user distribution remains a single self-contained main.py with requirements.txt and output/. All tests stay in tests/Polymarket.
