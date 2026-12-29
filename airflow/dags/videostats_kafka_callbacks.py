import logging

LOG_EVERY = 10_000

_consumed_total = 0


def check_kafka_message(message):
    """AwaitMessageSensor: вернуть True, когда в топике появилось сообщение."""
    val = message.value()
    if val:
        logging.info(
            "[AwaitMessageSensor] Сигнал из Kafka: topic=%s partition=%s offset=%s",
            message.topic(),
            message.partition(),
            message.offset(),
        )
        return True
    return False


def process_consumed_batch(messages):
    """ConsumeFromTopicOperator: вызывается один раз на батч.

    Сообщения не разбираем и не декодируем. Callback нужен только для того,
    чтобы ConsumeFromTopicOperator двигал offset и изредка писал прогресс.
    """
    global _consumed_total

    if not messages:
        return

    _consumed_total += len(messages)

    if _consumed_total == len(messages) or _consumed_total >= LOG_EVERY:
        logging.info(
            "[Consumed] total=%s batch=%s last_offset=%s",
            _consumed_total,
            len(messages),
            messages[-1].offset(),
        )
        _consumed_total %= LOG_EVERY
