import logging
import os
import signal
import sys
from multiprocessing import Event, Process

from src import config, db, kafka_consumer, parser

log = logging.getLogger("ingestor")


def _setup_logging() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _run_single(cfg: config.Config, stop_event) -> None:
    consumer = kafka_consumer.make_consumer(cfg)
    try:
        msgs = kafka_consumer.consume_events(consumer, cfg, stop_event)
        rows: list[dict] = []
        for m in msgs:
            try:
                rows.append(parser.parse(m))
            except Exception:
                log.exception("failed to parse message; skipping")

        if cfg.backfill:
            rows = parser.filter_window(rows, cfg.backfill_date)

        df = parser.to_dataframe(rows)
        inserted = db.insert_events(cfg, df, cfg.topic_name)
        log.info("run finished inserted=%d backfill=%s", inserted, cfg.backfill)

        if not cfg.backfill and msgs:
            consumer.commit(asynchronous=False)
            log.info("offsets committed")
        elif not cfg.backfill:
            log.info("no messages consumed; skipping commit")
    finally:
        consumer.close()


def _worker_entry(stop_event) -> None:
    _setup_logging()
    cfg = config.load()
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

    if cfg.workers == 1:
        _run_single(cfg, stop_event)
        return

    procs = [Process(target=_worker_entry, args=(stop_event,)) for _ in range(cfg.workers)]
    for p in procs:
        p.start()
    for p in procs:
        p.join()
    if any(p.exitcode for p in procs):
        sys.exit(1)


if __name__ == "__main__":
    run()
