# src/broker.py - с исправленными импортами
from multiprocessing import Queue, Process
from queue import Empty
from typing import List, Tuple
import time
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from process_channel import process_channel


def create_queues(channels: int = 8) -> Tuple[List[Queue], Queue]:
    """
    Создает очереди для системы.

    Args:
        channels: Количество каналов/процессов

    Returns:
        Tuple of (input_queues, result_queue)
    """
    input_queues = [Queue(maxsize=10) for _ in range(channels)]
    result_queue = Queue(maxsize=100)
    return input_queues, result_queue


def clear_all_queues(input_queues: List[Queue], result_queue: Queue) -> None:
    """Очищает все очереди от старых данных."""
    for q in input_queues:
        while not q.empty():
            try:
                q.get_nowait()
            except Empty:
                break

    while not result_queue.empty():
        try:
            result_queue.get_nowait()
        except Empty:
            break


def start_channel_processes(
        input_queues: List[Queue],
        result_queue: Queue
) -> List[Process]:
    """
    Запускает процессы обработки каналов.

    Args:
        input_queues: Список очередей входных данных
        result_queue: Общая очередь результатов

    Returns:
        Список запущенных процессов
    """
    processes = []
    for channel_id in range(len(input_queues)):
        process = Process(
            target=process_channel,
            args=(channel_id, input_queues[channel_id], result_queue),
            daemon=True
        )
        process.start()
        processes.append(process)

    return processes


def stop_channel_processes(
        processes: List[Process],
        input_queues: List[Queue]
) -> None:
    """
    Корректно останавливает процессы каналов.

    Args:
        processes: Список процессов для остановки
        input_queues: Очереди для отправки сигналов остановки
    """
    # Отправляем сигналы остановки
    for queue in input_queues:
        queue.put(None)

    # Ждем завершения процессов
    for process in processes:
        process.join(timeout=5)
        if process.is_alive():
            process.terminate()


def setup_broker() -> Tuple[List[Queue], Queue, List[Process]]:
    """
    Настраивает и запускает всю систему брокера.

    Returns:
        Tuple containing:
        - input_queues: очереди входных данных
        - result_queue: очередь результатов (InferenceResult)
        - processes: список запущенных процессов
    """
    # Создаем очереди
    input_queues, result_queue = create_queues()

    # Очищаем очереди
    clear_all_queues(input_queues, result_queue)

    # Запускаем процессы
    processes = start_channel_processes(input_queues, result_queue)

    # Даем время на инициализацию
    time.sleep(2)

    return input_queues, result_queue, processes


# Функция для интеграции с коллектором (будет дополнена в следующем PR)
def setup_broker_with_collector():
    """Заглушка для будущей интеграции с коллектором."""
    return setup_broker() + (None,)  # Возвращает collector как None


if __name__ == "__main__":
    # Простой тест работы брокера
    print("Testing broker setup with InferenceResult...")
    input_queues, result_queue, processes = setup_broker()

    print(f"Broker setup complete:")
    print(f"  - Input queues: {len(input_queues)}")
    print(f"  - Processes: {len(processes)}")
    print(f"  - Result queue ready for InferenceResult")

    # Останавливаем
    stop_channel_processes(processes, input_queues)
    print("Broker stopped")