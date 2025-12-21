import time
import numpy as np
import logging
from multiprocessing import Queue

from inference import do_inference
from collect import InferenceResult


def process_channel(channel_id: int, input_queue: Queue, result_queue: Queue) -> None:
    """
    Обрабатывает аудиоданные из входной очереди канала.

    Args:
        channel_id: Идентификатор канала (0-7)
        input_queue: Очередь входных аудиоданных (timestamp, audio_chunk)
        result_queue: Очередь для выходных результатов InferenceResult
    """
    logger = logging.getLogger(f"model.channel.{channel_id}")
    logger.info(f"Channel process {channel_id} started")

    try:
        while True:
            # Получаем данные из входной очереди
            data = input_queue.get()

            # Проверяем сигнал завершения
            if data is None:
                logger.info(f"Channel {channel_id} received stop signal")
                break

            timestamp, audio_chunk = data

            # Выполняем инференс
            start_time = time.time()
            category_pred, target_pred = do_inference(audio_chunk)
            inference_time = time.time() - start_time

            # Создаем структурированный результат
            result = InferenceResult(
                channel_id=channel_id,
                timestamp=timestamp,
                category_pred=category_pred,
                target_pred=target_pred
            )

            # Отправляем результат
            result_queue.put(result)

            logger.debug(
                f"Channel {channel_id} processed chunk in {inference_time:.3f}s - "
                f"Category: {category_pred[0]}({category_pred[1]:.2f}), "
                f"Target: {target_pred[0]}({target_pred[1]:.2f})"
            )

    except Exception as e:
        logger.error(f"Channel {channel_id} error: {e}", exc_info=True)
    finally:
        logger.info(f"Channel {channel_id} process stopped")