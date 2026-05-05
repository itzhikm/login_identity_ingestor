import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from multiprocessing import Event, Process

from src import config, db, kafka_consumer, parser

log = logging.getLogger("ingestor")


def _setup_logging() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _parse_messages(msgs: list) -> list[dict]:
    rows: list[dict] = []
    for m in msgs:
        try:
            rows.append(parser.parse(m))
        except Exception:
            log.exception("failed to parse message; skipping")
    return rows


def _run_backfill(cfg: config.Config, stop_event) -> None:
    pid = os.getpid()
    start_wall = _now_iso()
    start_perf = time.perf_counter()
    log.info(
        "----- BACKFILL START pid=%d at=%s topic=%s date=%s -----",
        pid, start_wall, cfg.topic_name, cfg.backfill_date.isoformat(),
    )

    inserted = 0
    consumer = kafka_consumer.make_consumer(cfg)
    try:
        msgs = kafka_consumer.drain(consumer, cfg, stop_event)
        rows = parser.filter_window(_parse_messages(msgs), cfg.backfill_date)
        df = parser.to_dataframe(rows)
        inserted = db.insert_events(cfg, df, cfg.topic_name)
        log.info("backfill finished inserted=%d", inserted)
    finally:
        consumer.close()
        duration = time.perf_counter() - start_perf
        log.info(
            "----- BACKFILL END   pid=%d at=%s duration=%.3fs inserted=%d -----",
            pid, _now_iso(), duration, inserted,
        )


def _run_incremental(cfg: config.Config, stop_event) -> None:
    pid = os.getpid()
    start_wall = _now_iso()
    start_perf = time.perf_counter()
    log.info(
        "----- INCREMENTAL START pid=%d at=%s topic=%s -----",
        pid, start_wall, cfg.topic_name,
    )

    consumer = kafka_consumer.make_consumer(cfg)
    kafka_consumer.subscribe(consumer, cfg)

    batches = 0
    total_inserted = 0
    try:
        while not stop_event.is_set():
            msgs = kafka_consumer.consume_batch(consumer, cfg)
            if not msgs:
                continue
            df = parser.to_dataframe(_parse_messages(msgs))
            inserted = db.insert_events(cfg, df, cfg.topic_name)
            consumer.commit(asynchronous=False)
            batches += 1
            total_inserted += inserted
            log.info(
                "batch #%d msgs=%d inserted=%d total=%d",
                batches, len(msgs), inserted, total_inserted,
            )
        log.info("stop signal received; exiting incremental loop")
    finally:
        consumer.close()
        duration = time.perf_counter() - start_perf
        log.info(
            "----- INCREMENTAL END   pid=%d at=%s duration=%.3fs batches=%d inserted=%d -----",
            pid, _now_iso(), duration, batches, total_inserted,
        )


def _run_single(cfg: config.Config, stop_event) -> None:
    if cfg.backfill:
        _run_backfill(cfg, stop_event)
    else:
        _run_incremental(cfg, stop_event)


def _worker_entry(stop_event) -> None:
    _setup_logging()
    cfg = config.load()
    log.info("worker pid=%d starting", os.getpid())
    _run_single(cfg, stop_event)


def run() -> None:
    _setup_logging()
    cfg = config.load()
    stop_event = Event()

    def _handle_signal(_signum, _frame):
        log.info("shutdown signal received")
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    start_wall = _now_iso()
    start_perf = time.perf_counter()
    log.info(
        "===== INGESTOR START at=%s backfill=%s backfill_date=%s workers=%d topic=%s =====",
        start_wall,
        cfg.backfill,
        cfg.backfill_date.isoformat() if cfg.backfill_date else "-",
        cfg.workers,
        cfg.topic_name,
    )

    exit_code = 0
    try:
        if cfg.workers == 1:
            _run_single(cfg, stop_event)
        else:
            procs = [Process(target=_worker_entry, args=(stop_event,)) for _ in range(cfg.workers)]
            for p in procs:
                p.start()
            for p in procs:
                p.join()
            failed = [p.exitcode for p in procs if p.exitcode]
            if failed:
                log.error("workers failed exit_codes=%s", failed)
                exit_code = 1
    finally:
        duration = time.perf_counter() - start_perf
        log.info(
            "===== INGESTOR END   at=%s duration=%.3fs exit_code=%d =====",
            _now_iso(), duration, exit_code,
        )

    if exit_code:
        sys.exit(exit_code)


if __name__ == "__main__":
    run()
