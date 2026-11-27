"""Six public strategy reports; all legacy diagnostics stay in _technical."""
from pathlib import Path
import shutil

FILES=(
    "01_intra_market.txt",
    "02_combinatorial.txt",
    "03_multi_outcome.txt",
    "04_market_making.txt",
    "05_broadcast_lead.txt",
    "06_late_entry.txt",
)
LEGACY=("taker.txt","maker.txt","review.txt","market_making.txt","volatility.txt",
        "multi_outcome.txt","multi_review.txt","market_dynamics.txt","late_entry.txt",
        "lag_review.txt","paper_replay.txt","arbitrage_replay.txt","risk_review.txt")


def technical_dir(out):
    t=out/"_technical"
    t.mkdir(parents=True,exist_ok=True)
    # Migrate only known generated names; never delete unrelated user files.
    for name in (*LEGACY,"history.json","research.sqlite3","research.sqlite3.gz","summary.json","live_summary.json"):
        src=out/name
        dst=t/name
        if src.is_file() and not dst.exists():
            src.replace(dst)
    return t


def publish(out,t,data,rows,header,format_row):
    def score(r):
        return max(v["roi"] for mode in ("Taker","Maker") if (v:=r.get(mode)) is not None)
    def key(r):
        return (-score(r),-r["volume"],r["end"].timestamp() if r["end"] else float("inf"))
    markets=data["markets"]
    counts={}
    for filename,title,predicate in [
        (FILES[0],"1. ВНУТРИРЫНОЧНЫЙ АРБИТРАЖ",lambda r:r["kind"].startswith("Полный набор")),
        (FILES[1],"2. КОМБИНАТОРНЫЙ АРБИТРАЖ",lambda r:not r["kind"].startswith("Полный набор")),
    ]:
        selected=sorted((r for r in rows if predicate(r)),key=key)
        counts[filename]=len(selected)
        text=title+"\n"+header
        text+="Сортировка по наибольшей расчётной доходности из Taker и Maker, затем объёму и endDate. Maker — условная доходность. Спорные варианты отмечены отдельно внутри записи.\n\n"
        text+="\n\n".join(format_row(r,markets,i) for i,r in enumerate(selected,1)) if selected else "Положительные сценарии не найдены.\n"
        (out/filename).write_text(text,encoding="utf-8")
    def read(name):
        p=t/name
        return p.read_text(encoding="utf-8") if p.exists() else "Данные не сформированы."
    (out/FILES[2]).write_text("3. МУЛЬТИ-ИСХОДНЫЙ АРБИТРАЖ\n"+read("multi_outcome.txt"),encoding="utf-8")
    (out/FILES[3]).write_text("4. МАРКЕТ-МЕЙКИНГ\n"+read("market_dynamics.txt")+
        "\n\n=== TOP-50 ВОЛАТИЛЬНЫХ КОНТРАКТОВ ===\n"+read("volatility.txt")+
        "\n\nИсторические тесты и дополнительные показатели: _technical/paper_replay.txt.\n",encoding="utf-8")
    (out/FILES[4]).write_text("5. ОПЕРЕЖЕНИЕ ТРАНСЛЯЦИИ / ЗАПАЗДЫВАНИЕ\n"+read("lag_review.txt")+
        "\nБез независимого подтверждения результата направление сделки и доходность Taker/Maker не определяются.\n",encoding="utf-8")
    (out/FILES[5]).write_text("6. ПОЗДНИЙ ВХОД\n"+read("late_entry.txt"),encoding="utf-8")
    # Remove legacy duplicates from the public directory only after all six
    # files were written successfully. Technical data is already preserved.
    for name in (*LEGACY,"history.json","research.sqlite3","research.sqlite3.gz","summary.json","live_summary.json"):
        p=out/name
        if p.is_file() and (t/name).exists():
            p.unlink()
    return counts
