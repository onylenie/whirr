import queue
import time
import logging
import threading
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass
from queue import Empty


@dataclass(frozen=True)
class InferenceResult:
    """Результат инференса для одного канала.

    Attributes:
        channel_id: ID канала (0-7)
        timestamp: Временная метка аудиофрагмента
        category_pred: Tuple[category_id, confidence]
        target_pred: Tuple[target_id, confidence]
    """
    channel_id: int
    timestamp: float
    category_pred: Tuple[int, float]
    target_pred: Tuple[int, float]


class CollectorConfig:
    """Конфигурация модуля коллектора."""
    CHANNELS_COUNT: int = 8
    SYNC_TIMEOUT: float = 2.0  # таймаут в секундах
    COLLECT_LOGGER: str = "model.collect"


class ResultCollector:
    """Сборщик и синхронизатор результатов инференса."""

    def __init__(self, result_queue: queue.Queue):
        self.result_queue = result_queue
        self.sync_timeout = CollectorConfig.SYNC_TIMEOUT
        self.channels_count = CollectorConfig.CHANNELS_COUNT

        self.pending_results: Dict[float, Dict[int, InferenceResult]] = {}

        self.logger = logging.getLogger("system")
        self.collect_logger = logging.getLogger(CollectorConfig.COLLECT_LOGGER)

        self._running = False
        self._thread: Optional[threading.Thread] = None

        # Статистика
        self.processed_count = 0
        self.complete_sets_count = 0

    def start(self) -> None:
        """Запуск процесса сбора результатов в отдельном потоке."""
        if self._running:
            return

        self._running = True
        self._thread = threading.Thread(target=self._collect_loop, daemon=True)
        self._thread.start()

        self.logger.info("Result collector started")

    def stop(self) -> None:
        """Остановка процесса сбора результатов."""
        self._running = False
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        self.logger.info("Result collector stopped")

    def _collect_loop(self) -> None:
        """Основной цикл сбора результатов из очереди."""
        while self._running:
            try:
                # Чтение с таймаутом для возможности прерывания
                result = self.result_queue.get(timeout=1.0)
                self.processed_count += 1

                self._process_single_result(result)
                self._cleanup_expired_results()

            except Empty:
                continue
            except Exception as e:
                self.logger.error(f"Error in collect loop: {e}")
                time.sleep(0.1)

    def _process_single_result(self, result: InferenceResult) -> None:
        """Обработать один результат инференса."""
        timestamp = result.timestamp

        if timestamp not in self.pending_results:
            self.pending_results[timestamp] = {}

        self.pending_results[timestamp][result.channel_id] = result

        self.collect_logger.debug(
            f"Received result - Channel: {result.channel_id}, "
            f"Timestamp: {timestamp:.4f}, "
            f"Pending sets: {len(self.pending_results)}"
        )

        current_set = self.pending_results[timestamp]
        if len(current_set) == self.channels_count:
            self._process_complete_set(timestamp)

    def _process_complete_set(self, timestamp: float) -> None:
        """Обработать полный набор из всех каналов."""
        results = self.pending_results[timestamp]

        channel_ids = sorted(results.keys())
        categories = [
            f"ch{ch}:cat{results[ch].category_pred[0]}({results[ch].category_pred[1]:.2f})"
            for ch in channel_ids
        ]

        self.collect_logger.info(
            f"Complete set - Time: {timestamp:.4f}, "
            f"Channels: {channel_ids}, "
            f"Categories: {categories}"
        )

        del self.pending_results[timestamp]
        self.complete_sets_count += 1

    def _cleanup_expired_results(self) -> None:
        """Удалить устаревшие неполные наборы."""
        current_time = time.time()
        expired_timestamps = []

        for timestamp, results in self.pending_results.items():
            if current_time - timestamp > self.sync_timeout:
                expired_timestamps.append(timestamp)

                received_channels = sorted(results.keys())
                missing_channels = [
                    ch for ch in range(self.channels_count)
                    if ch not in results
                ]

                self.collect_logger.warning(
                    f"Expired set - Time: {timestamp:.4f}, "
                    f"Received: {received_channels}, "
                    f"Missing: {missing_channels}, "
                    f"Timeout: {self.sync_timeout}s"
                )

        # Удалить устаревшие наборы
        for timestamp in expired_timestamps:
            del self.pending_results[timestamp]

    def get_status(self) -> Dict:
        """Получить текущий статус коллектора."""
        return {
            "pending_sets": len(self.pending_results),
            "pending_channels": sum(len(channels) for channels in self.pending_results.values()),
            "processed_results": self.processed_count,
            "complete_sets": self.complete_sets_count,
            "sync_timeout": self.sync_timeout,
            "channels_count": self.channels_count,
            "is_running": self._running
        }


_collector: Optional[ResultCollector] = None
_result_queue: Optional[queue.Queue] = None


def setup_collector(result_queue: Optional[queue.Queue] = None) -> ResultCollector:
    """Настройка коллектора результатов."""
    if result_queue is None:
        result_queue = queue.Queue()

    global _collector, _result_queue
    _result_queue = result_queue
    _collector = ResultCollector(result_queue)
    return _collector


def get_collector() -> Optional[ResultCollector]:
    """Получить текущий экземпляр коллектора."""
    return _collector


def get_result_queue() -> Optional[queue.Queue]:
    """Получить очередь результатов."""
    return _result_queue