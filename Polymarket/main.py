"""Start Polymarket from the packaged runtime."""
from pathlib import Path
import runpy

if __name__ == "__main__":
    runpy.run_path(str(Path(__file__).resolve().with_name("bot.pyz")), run_name="__main__")
