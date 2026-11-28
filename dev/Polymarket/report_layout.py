"""One public arbitrage report; preserve older reports in a technical archive."""
FILES=("arbitrage.txt",)
OLD_PUBLIC=("01_arbitrage.txt","02_market_making.txt","03_late_entry.txt",
            "01_intra_market.txt","02_combinatorial.txt","03_multi_outcome.txt",
            "04_market_making.txt","05_broadcast_lead.txt","06_late_entry.txt",
            "taker.txt","maker.txt","review.txt","market_making.txt","volatility.txt",
            "multi_outcome.txt","multi_review.txt","market_dynamics.txt","late_entry.txt",
            "lag_review.txt","paper_replay.txt","arbitrage_replay.txt","risk_review.txt")

def technical_dir(out):
    t=out/"_technical"
    t.mkdir(parents=True,exist_ok=True)
    for folder in (out,out/"reports"):
        for name in OLD_PUBLIC:
            src=folder/name
            if src.is_file():
                archive=t/"previous_layout";archive.mkdir(exist_ok=True)
                dst=archive/name
                n=1
                while dst.exists():
                    dst=archive/(str(n)+"_"+name);n+=1
                src.replace(dst)
    return t
