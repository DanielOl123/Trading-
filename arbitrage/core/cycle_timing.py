"""Console-only timing; monotonic durations and adaptive forecasts."""
import time
import sys
from collections import deque
from datetime import datetime, timedelta
from statistics import median
from core.collector import ZONE


def duration(seconds):
    seconds=max(0,float(seconds))
    if seconds<60:
        return f"{seconds:.1f} с"
    minutes=int(seconds//60)
    return f"{minutes} мин {seconds-minutes*60:.1f} с"


def local_time():
    return datetime.now(ZONE)


def progress_bar(processed,total,width=24):
    ratio=min(1,max(0,processed/total)) if total else 1
    filled=int(ratio*width)
    bar="="*filled
    if filled<width:
        bar+=">"+ "-"*(width-filled-1)
    return f"[{bar}] {ratio*100:5.1f}%"


class CycleTimer:
    def __init__(self, initial=20, window=5):
        self.initial=initial
        self.samples=deque(maxlen=window)
        self.number=0
        self.started=None
        self.expected=None
        self.units=0
        self.last_progress=0
        self.inline=bool(getattr(sys.stdout,"isatty",lambda:False)())
        self.line_width=0

    def forecast(self,units):
        comparable=[elapsed*units/count for count,elapsed in self.samples
                    if count>0 and units>0 and .5<=units/count<=2]
        if comparable:
            return median(comparable),"медиана последних успешных циклов с поправкой на число стаканов"
        return max(3,self.initial*max(1,units)/23668),"начальный ориентир, не замер текущего компьютера"

    def begin(self,units):
        self.number+=1
        self.units=units
        self.expected,source=self.forecast(units)
        self.started=time.monotonic()
        self.last_progress=self.started
        wall=local_time()
        eta=wall+timedelta(seconds=self.expected)
        print(f"\n[{wall:%H:%M:%S}] Цикл #{self.number} | стаканов: {units:,} | прогноз: ~{duration(self.expected)} | ожидаемое завершение: {eta:%H:%M:%S} DE",flush=True)
        print(f"  Основание: {source}.",flush=True)
        self.show(f"  #{self.number} {progress_bar(0,self.units)} | 0/{self.units:,} | осталось ~{duration(self.expected)}")

    def show(self,line):
        if self.inline:
            self.line_width=max(self.line_width,len(line))
            print("\r"+line.ljust(self.line_width),end="",flush=True)
        else:
            print(line,flush=True)

    def end_line(self):
        if self.inline and self.line_width:
            print(flush=True)
            self.line_width=0

    def progress(self,processed,received):
        now=time.monotonic()
        if self.started is None or now-self.last_progress<(0.5 if self.inline else 1):
            return
        self.last_progress=now
        elapsed=now-self.started
        if processed>=self.units:
            eta="финальная обработка"
        elif processed>0:
            remaining=max(0,elapsed*(self.units-processed)/processed)
            eta="осталось ~"+duration(remaining)
        elif elapsed<self.expected:
            eta="осталось ~"+duration(self.expected-elapsed)
        else:
            eta="ожидание ответа"
        self.show(f"  #{self.number} {progress_bar(processed,self.units)} | {processed:,}/{self.units:,} | прошло {duration(elapsed)} | {eta}")

    def finish(self,received,missing,signals,success=True):
        if self.started is None:
            return
        elapsed=time.monotonic()-self.started
        if success and self.units>0:
            self.samples.append((self.units,elapsed))
        self.show(f"  #{self.number} {progress_bar(received,self.units)} | {received:,}/{self.units:,} | факт {duration(elapsed)} | "+("готово" if success else f"неполный цикл, недоступно {missing:,}"))
        self.end_line()
        error=elapsed-self.expected
        sign="+" if error>=0 else "-"
        label="завершён" if success else "прерван / неполный"
        print(f"[{local_time():%H:%M:%S}] Цикл #{self.number} {label} | прогноз {duration(self.expected)} | факт {duration(elapsed)} | отклонение {sign}{duration(abs(error))} | получено {received:,} | недоступно {missing:,} | сигналов {signals}",flush=True)
        if self.samples:
            avg=sum(v for _,v in self.samples)/len(self.samples)
            print(f"  Среднее время последних {len(self.samples)} успешных циклов: {duration(avg)}.",flush=True)
        self.started=None
