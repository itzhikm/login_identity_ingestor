import logging

from confluent_kafka import Consumer

from .config import Config

log = logging.getLogger("ingestor.kafka")


def make_consumer(cfg: Config) -> Consumer:
    if cfg.backfill:
        group_id = f"identity_pipeline_{cfg.backfill_date.isoformat()}"
    else:
        group_id = cfg.incremental_group_id

    log.info(
        "creating consumer bootstrap=%s topic=%s group_id=%s backfill=%s",
        cfg.kafka_bootstrap_servers,
        cfg.topic_name,
        group_id,
        cfg.backfill,
    )

    return Consumer({
        "bootstrap.servers": cfg.kafka_bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })


def subscribe(consumer: Consumer, cfg: Config) -> None:
    log.info("subscribing topic=%s", cfg.topic_name)
    consumer.subscribe([cfg.topic_name])


def consume_batch(consumer: Consumer, cfg: Config) -> list:
    msgs = consumer.consume(num_messages=cfg.batch_size, timeout=cfg.poll_timeout_seconds)
    if not msgs:
        return []
    ok = []
    for m in msgs:
        err = m.error()
        if err is not None:
            log.error("kafka message error: %s", err)
            continue
        ok.append(m)
    return ok


def drain(consumer: Consumer, cfg: Config, stop_event) -> list:
    subscribe(consumer, cfg)

    collected = []
    empty = 0
    polls = 0
    while empty < cfg.max_empty_polls and not stop_event.is_set():
        batch = consume_batch(consumer, cfg)
        polls += 1
        if not batch:
            empty += 1
            log.debug("empty poll %d/%d", empty, cfg.max_empty_polls)
            continue
        empty = 0
        collected.extend(batch)
        log.info("poll #%d ok=%d total=%d", polls, len(batch), len(collected))

    if stop_event.is_set():
        log.info("stop signal received; exiting drain loop")

    log.info(
        "drain finished polls=%d collected=%d empty_streak=%d",
        polls,
        len(collected),
        empty,
    )
    return collected
