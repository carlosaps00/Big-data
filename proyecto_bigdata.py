import csv
import json
import math
import random
import statistics
import threading
import time
from collections import defaultdict, deque
from queue import Queue
from typing import Any, Callable, Dict, Iterable, List, Tuple, Optional
import os
import urllib.request

# ===========================
# 0) UTILIDADES GENERALES
# ===========================
def ensure_dir(path: str):
    os.makedirs(path, exist_ok=True)

def write_json(path: str, obj: Any):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)

def append_jsonl(path: str, obj: Any):
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")

def write_csv(path: str, rows: List[Dict[str, Any]], fieldnames: List[str]):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for r in rows:
            w.writerow(r)

# ==================================================
# 1) MINI-Spark: RDD y DataFrame
# ==================================================
class RDD:
    def __init__(self, data: Iterable[Any]):
        self._data = list(data)

    def map(self, func: Callable[[Any], Any]) -> "RDD":
        return RDD(func(x) for x in self._data)

    def filter(self, func: Callable[[Any], bool]) -> "RDD":
        return RDD(x for x in self._data if func(x))

    def flatMap(self, func: Callable[[Any], Iterable[Any]]) -> "RDD":
        out = []
        for x in self._data:
            out.extend(list(func(x)))
        return RDD(out)

    def groupByKey(self) -> "RDD":
        d = defaultdict(list)
        for k, v in self._data:
            d[k].append(v)
        return RDD(list(d.items()))

    def reduceByKey(self, func: Callable[[Any, Any], Any]) -> "RDD":
        d = {}
        for k, v in self._data:
            if k in d:
                d[k] = func(d[k], v)
            else:
                d[k] = v
        return RDD(list(d.items()))

    def collect(self) -> List[Any]:
        return list(self._data)

    def count(self) -> int:
        return len(self._data)

    def take(self, n: int) -> List[Any]:
        return list(self._data[:n])

    def reduce(self, func: Callable[[Any, Any], Any]) -> Any:
        it = iter(self._data)
        try:
            acc = next(it)
        except StopIteration:
            raise ValueError("Reduce on empty RDD")
        for x in it:
            acc = func(acc, x)
        return acc

class DataFrame:
    def __init__(self, rows: List[Dict[str, Any]]):
        self.rows = rows

    @property
    def columns(self) -> List[str]:
        return list(self.rows[0].keys()) if self.rows else []

    def select(self, *cols: str) -> "DataFrame":
        return DataFrame([{c: r.get(c) for c in cols} for r in self.rows])

    def where(self, pred: Callable[[Dict[str, Any]], bool]) -> "DataFrame":
        return DataFrame([r for r in self.rows if pred(r)])

    def withColumn(self, col: str, func: Callable[[Dict[str, Any]], Any]) -> "DataFrame":
        new_rows = []
        for r in self.rows:
            nr = dict(r)
            nr[col] = func(r)
            new_rows.append(nr)
        return DataFrame(new_rows)

    def groupBy(self, *cols: str) -> "GroupedData":
        return GroupedData(self.rows, cols)

    def toRDD(self) -> RDD:
        return RDD(self.rows)

    def show(self, n: int = 5):
        head = self.rows[:n]
        if not head:
            print("(DataFrame vacío)")
            return
        cols = self.columns
        widths = {c: max(len(c), *(len(str(r.get(c))) for r in head)) for c in cols}
        print(" | ".join(c.ljust(widths[c]) for c in cols))
        print("-+-".join("-" * widths[c] for c in cols))
        for r in head:
            print(" | ".join(str(r.get(c)).ljust(widths[c]) for c in cols))

class GroupedData:
    def __init__(self, rows: List[Dict[str, Any]], keys: Tuple[str, ...]):
        self.rows = rows
        self.keys = keys

    def agg(self, **agg_funcs: Dict[str, Callable[[List[Any]], Any]]) -> DataFrame:
        buckets = defaultdict(list)
        for r in self.rows:
            k = tuple(r.get(col) for col in self.keys)
            buckets[k].append(r)

        out = []
        for k, group in buckets.items():
            row = {col: k[i] for i, col in enumerate(self.keys)}
            for new_col, spec in agg_funcs.items():
                colname, func = spec["col"], spec["func"]
                vals = [g.get(colname) for g in group if g.get(colname) is not None]
                row[new_col] = func(vals) if vals else None
            out.append(row)
        return DataFrame(out)

# ==================================================
# 2) DATASET EMBEBIDO (100 filas)
# ==================================================
EMBEDDED_CSV = "id,timestamp,category,amount,country\n" + "\n".join([
    f"{i},2025-10-01T{10 + (i // 6):02d}:{(i * 5) % 60:02d}:00,"
    f"{random.choice(['food','transport','health','entertainment','other'])},"
    f"{round(random.uniform(5,100),2)},{random.choice(['CO','PE','MX','CL'])}"
    for i in range(1, 101)
])

def load_dataset(source: str = "embedded") -> List[Dict[str, Any]]:
    if source == "embedded":
        text = EMBEDDED_CSV
    elif source.startswith("url:"):
        url = source[4:]
        with urllib.request.urlopen(url) as resp:
            text = resp.read().decode("utf-8")
    else:
        with open(source, "r", encoding="utf-8") as f:
            text = f.read()

    rows: List[Dict[str, Any]] = []
    reader = csv.DictReader(text.splitlines())
    for r in reader:
        rows.append(dict(r))
    return rows

# ==================================================
# 3) PIPELINE BATCH
# ==================================================
def to_float_safe(x: Any) -> Optional[float]:
    try:
        return float(x)
    except Exception:
        return None

def batch_pipeline(dataset_rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    print("\n=== BATCH: Inicio ===")

    df_raw = DataFrame(dataset_rows)
    print("\nMuestra (raw):")
    df_raw.show(5)

    df_clean = (
        df_raw
        .withColumn("amount_float", lambda r: to_float_safe(r.get("amount")))
        .where(lambda r: r["amount_float"] is not None and r["amount_float"] >= 0.0)
    )

    print("\nMuestra (clean):")
    df_clean.select("id", "timestamp", "category", "amount_float", "country").show(5)

    rdd = df_clean.toRDD()

    cat_counts = (
        rdd.map(lambda r: (r["category"], 1))
           .reduceByKey(lambda a, b: a + b)
           .collect()
    )

    cat_sums = (
        rdd.map(lambda r: (r["category"], r["amount_float"]))
           .reduceByKey(lambda a, b: a + b)
           .collect()
    )

    stats = {}
    amounts = [r["amount_float"] for r in df_clean.rows]
    if amounts:
        stats = {
            "count": len(amounts),
            "min": min(amounts),
            "max": max(amounts),
            "mean": statistics.mean(amounts),
            "median": statistics.median(amounts),
            "stdev": statistics.pstdev(amounts),
        }

    by_country = (
        df_clean.groupBy("country")
        .agg(
            total={"col": "amount_float", "func": sum},
            avg={"col": "amount_float", "func": (lambda xs: sum(xs) / len(xs) if xs else None)},
            n={"col": "amount_float", "func": len},
        )
    ).rows

    ensure_dir("resultados")
    write_csv("resultados/clean.csv", df_clean.rows,
              fieldnames=df_clean.columns + (["amount_float"] if "amount_float" not in df_clean.columns else []))

    write_json("resultados/eda.json", {
        "category_counts": cat_counts,
        "category_sums": cat_sums,
        "amount_stats": stats,
        "by_country": by_country
    })

    print("\n=== BATCH: Resultados ===")
    print("Conteo por categoría:", cat_counts)
    print("Suma por categoría:", cat_sums)
    print("Stats amount:", stats)
    print("Por país:", by_country)
    return {
        "cat_counts": cat_counts,
        "cat_sums": cat_sums,
        "stats": stats,
        "by_country": by_country
    }

# ==================================================
# 4) STREAMING SIMULADO (Kafka + Spark Streaming)
# ==================================================
class KafkaTopic:
    def __init__(self):
        self.q = Queue()

    def send(self, message: Dict[str, Any]):
        self.q.put(message)

    def poll_batch(self, max_items: int, timeout_sec: float) -> List[Dict[str, Any]]:
        items = []
        t0 = time.time()
        while len(items) < max_items:
            remaining = timeout_sec - (time.time() - t0)
            if remaining <= 0:
                break
            try:
                item = self.q.get(timeout=remaining)
                items.append(item)
            except Exception:
                break
        return items

class Producer(threading.Thread):
    def __init__(self, topic: KafkaTopic, source_rows: List[Dict[str, Any]], interval_sec: float = 0.2, loop: bool = True):
        super().__init__(daemon=True)
        self.topic = topic
        self.rows = list(source_rows)
        self.interval = interval_sec
        self.loop = loop
        self._stop = threading.Event()

    def stop(self):
        self._stop.set()

    def run(self):
        i = 0
        while not self._stop.is_set():
            if i >= len(self.rows):
                if self.loop:
                    i = 0
                else:
                    break
            msg = dict(self.rows[i])
            msg["ts_ingest"] = time.time()
            self.topic.send(msg)
            i += 1
            time.sleep(self.interval)

class SparkStreamingSim:
    def __init__(self, topic: KafkaTopic, batch_duration: float = 2.0, window_size: int = 4):
        self.topic = topic
        self.batch_duration = batch_duration
        self.window_size = window_size
        self.window = deque(maxlen=window_size)
        self.running = False

    def _process_batch(self, batch: List[Dict[str, Any]]) -> Dict[str, Any]:
        clean = []
        for r in batch:
            amt = to_float_safe(r.get("amount"))
            if amt is not None and amt >= 0:
                r2 = dict(r)
                r2["amount_float"] = amt
                clean.append(r2)

        counts = defaultdict(int)
        sums = defaultdict(float)
        for r in clean:
            c = r.get("category")
            counts[c] += 1
            sums[c] += r["amount_float"]

        lot_stats = {
            "batch_size": len(batch),
            "clean_size": len(clean),
            "counts": dict(counts),
            "avg_per_category": {k: (sums[k] / counts[k]) for k in counts} if counts else {}
        }
        return lot_stats

    def start(self, duration_sec: float = 15.0, persist_path: str = "resultados/stream_metrics.jsonl"):
        ensure_dir("resultados")
        self.running = True
        t_end = time.time() + duration_sec
        print("\n=== STREAMING: Iniciando ===")
        while time.time() < t_end and self.running:
            batch = self.topic.poll_batch(max_items=1000, timeout_sec=self.batch_duration)
            metrics = self._process_batch(batch)
            self.window.append(metrics)

            total_clean = sum(m["clean_size"] for m in self.window) or 1
            sum_counts = defaultdict(int)
            for m in self.window:
                for k, v in m["counts"].items():
                    sum_counts[k] += v

            window_avg = {k: v / total_clean for k, v in sum_counts.items()}
            snapshot = {
                "t": time.time(),
                "batch_metrics": metrics,
                "window_categories_avg_per_event": window_avg
            }
            append_jsonl(persist_path, snapshot)

            os.system("cls" if os.name == "nt" else "clear")
            print("=== Spark Streaming (simulado) ===")
            print(f"Lote de {metrics['batch_size']} eventos (limpios: {metrics['clean_size']})")
            print("Conteos por categoría (lote):", metrics["counts"])
            print("Promedios por categoría (lote):", {k: round(v, 2) for k, v in metrics["avg_per_category"].items()})
            print("Promedios normalizados por ventana (aprox.):",
                  {k: round(v, 4) for k, v in window_avg.items()})
            print("(Guardando métricas en resultados/stream_metrics.jsonl)")
        print("\n=== STREAMING: Finalizado ===")
        self.running = False

# ==================================================
# 5) MAIN
# ==================================================
def main():
    source = "embedded"
    rows = load_dataset(source)
    batch_pipeline(rows)
    topic = KafkaTopic()
    producer = Producer(topic, rows)
    producer.start()
    streaming = SparkStreamingSim(topic, batch_duration=2.0, window_size=4)
    try:
        streaming.start(duration_sec=15.0)
    finally:
        producer.stop()

if __name__ == "__main__":
    main()
