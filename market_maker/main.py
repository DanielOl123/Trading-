"""Reserved independent entry point for Market Maker; no trading logic yet."""
import argparse
from config import BOT_NAME


def main(argv=None):
    parser=argparse.ArgumentParser(description=f"{BOT_NAME}: not implemented yet")
    parser.parse_args(argv)
    print(f"{BOT_NAME}: not implemented yet. No market connections or orders.")
    return 0


if __name__=="__main__":
    raise SystemExit(main())
