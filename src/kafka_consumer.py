import logging

from confluent_kafka import Consumer

from .config import Config

log = logging.getLogger("ingestor.kafka")


def make_consumer(cfg: Config) -> Consumer:
    if cfg.backfill:
        group_id = f"identity_pipeline_{cfg.backfill_date.isoformat()}"
    else:
        group_id = cfg.incremental_group_id

    return Consumer({
        "bootstrap.servers": cfg.kafka_bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })


def consume_events(consumer: Consumer, cfg: Config, stop_event) -> list:
    consumer.subscribe([cfg.topic_name])
    collected = []
    empty = 0
    while empty < cfg.max_empty_polls and not stop_event.is_set():
        msgs = consumer.consume(num_messages=cfg.batch_size, timeout=cfg.poll_timeout_seconds)
        if not msgs:
            empty += 1
            continue
        empty = 0
        for m in msgs:
            err = m.error()
            if err is not None:
                log.error("kafka message error: %s", err)
                continue
            collected.append(m)
    return collected
