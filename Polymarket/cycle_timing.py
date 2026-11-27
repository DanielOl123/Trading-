"""Console-only timing; monotonic durations and adaptive forecasts."""
import time
from collections import deque
from datetime import datetime, timedelta
from statistics import median
from collector import ZONE


def duration(seconds):
    seconds=max(0,float(seconds))
    if seconds<60:
        return f"{seconds:.1f} с"
    minutes=int(seconds//60)
    return f"{minutes} мин {seconds-minutes*60:.1f} с"


def local_time():
    return datetime.now(ZONE)


class CycleTimer:
    def __init__(self, initial=20, window=5):
        self.initial=initial
        self.samples=deque(maxlen=window)
        self.number=0
        self.started=None
        self.expected=None
        self.units=0
        self.last_progress=0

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

    def progress(self,processed,received):
        now=time.monotonic()
        if self.started is None or now-self.last_progress<5:
            return
        self.last_progress=now
        elapsed=now-self.started
        # The estimate is throughput-based, not a deadline or guarantee.
        remaining=max(0,elapsed*(self.units-processed)/processed) if processed>0 else None
        eta=duration(remaining) if remaining is not None else "пока неизвестно"
        percent=100*processed/self.units if self.units else 100
        print(f"  Цикл #{self.number}: {processed:,}/{self.units:,} ({percent:.1f}%) | получено {received:,} | прошло {duration(elapsed)} | ориентировочно осталось {eta}",flush=True)

    def finish(self,received,missing,signals,success=True):
        if self.started is None:
            return
        elapsed=time.monotonic()-self.started
        if success and self.units>0:
            self.samples.append((self.units,elapsed))
        error=elapsed-self.expected
        sign="+" if error>=0 else "-"
        label="завершён" if success else "прерван / неполный"
        print(f"[{local_time():%H:%M:%S}] Цикл #{self.number} {label} | прогноз {duration(self.expected)} | факт {duration(elapsed)} | отклонение {sign}{duration(abs(error))} | получено {received:,} | недоступно {missing:,} | сигналов {signals}",flush=True)
        if self.samples:
            avg=sum(v for _,v in self.samples)/len(self.samples)
            print(f"  Среднее время последних {len(self.samples)} успешных циклов: {duration(avg)}.",flush=True)
        self.started=None
