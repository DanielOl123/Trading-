"""Three public strategy reports. Internal diagnostics are kept separately."""
FILES=("01_arbitrage.txt","02_market_making.txt","03_late_entry.txt")
OLD_PUBLIC=("01_intra_market.txt","02_combinatorial.txt","03_multi_outcome.txt",
            "04_market_making.txt","05_broadcast_lead.txt","06_late_entry.txt")
LEGACY=("taker.txt","maker.txt","review.txt","market_making.txt","volatility.txt",
        "multi_outcome.txt","multi_review.txt","market_dynamics.txt","late_entry.txt",
        "lag_review.txt","paper_replay.txt","arbitrage_replay.txt","risk_review.txt")
TECH=(*LEGACY,"history.json","research.sqlite3","research.sqlite3.gz","summary.json","live_summary.json")


def technical_dir(out):
    t=out/"_technical"
    t.mkdir(parents=True,exist_ok=True)
    for name in TECH:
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
    def read(name):
        p=t/name
        return p.read_text(encoding="utf-8") if p.exists() else "Данные не сформированы."
    sections=["1. АРБИТРАЖ\n"+header+
              "В каждом разделе сортировка по наибольшей расчётной доходности Taker/Maker, затем объёму и endDate. Maker условен. Спорные варианты отмечены внутри записи."]
    for name,title,predicate in [
        ("intra_market","A. ВНУТРИРЫНОЧНЫЙ АРБИТРАЖ",lambda r:r["kind"].startswith("Полный набор")),
        ("combinatorial","B. КОМБИНАТОРНЫЙ АРБИТРАЖ",lambda r:not r["kind"].startswith("Полный набор")),
    ]:
        selected=sorted((r for r in rows if predicate(r)),key=key)
        counts[name]=len(selected)
        sections.append("\n=== "+title+" ===\n\n"+
                        ("\n\n".join(format_row(r,markets,i) for i,r in enumerate(selected,1)) if selected else "Положительные сценарии не найдены.\n"))
    sections.append("\n=== C. МУЛЬТИ-ИСХОДНЫЙ АРБИТРАЖ ===\n"+read("multi_outcome.txt"))
    texts=("\n".join(sections),
           "2. МАРКЕТ-МЕЙКИНГ\n"+read("market_dynamics.txt")+
           "\n\n=== TOP-50 ВОЛАТИЛЬНЫХ КОНТРАКТОВ ===\n"+read("volatility.txt")+
           "\n\nИсторические тесты: _technical/paper_replay.txt.\n",
           "3. ПОЗДНИЙ ВХОД\n"+read("late_entry.txt"))
    for name,text in zip(FILES,texts):
        tmp=out/(name+".tmp")
        tmp.write_text(text,encoding="utf-8-sig")
        tmp.replace(out/name)
    # Archive only known generated names; never touch unrelated user files.
    archive=t/"previous_layout"
    for name in OLD_PUBLIC:
        src=out/name
        if src.is_file():
            archive.mkdir(exist_ok=True)
            src.replace(archive/name)
    for name in TECH:
        p=out/name
        if p.is_file() and (t/name).exists():
            p.unlink()
    return counts
