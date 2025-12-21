import sys
import os
import time
import queue
import logging

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

try:
    from collect import InferenceResult, setup_collector
except ImportError:
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
    from src.collect import InferenceResult, setup_collector


def test_basic_grouping():
    """Тест базовой группировки результатов."""
    print("Тестирование базовой группировки...")

    # Создаем очередь и коллектор
    result_queue = queue.Queue()
    collector = setup_collector(result_queue)

    # Запускаем коллектор
    collector.start()

    # Создаем тестовые результаты для одного временного окна
    timestamp = time.time()
    for channel_id in range(8):
        result = InferenceResult(
            channel_id=channel_id,
            timestamp=timestamp,
            category_pred=(channel_id % 5, 0.9),  # 5 категорий
            target_pred=(channel_id % 7, 0.8)  # 7 таргетов
        )
        result_queue.put(result)

    # Даем время на обработку
    time.sleep(0.5)

    # Проверяем статус
    status = collector.get_status()
    print(f"  Статус: {status}")

    # Останавливаем коллектор
    collector.stop()

    # Проверяем, что все наборы обработаны
    assert status["complete_sets"] == 1, f"Ожидалось 1 полный набор, получено {status['complete_sets']}"
    assert status["pending_sets"] == 0, f"Ожидалось 0 pending наборов, получено {status['pending_sets']}"

    print("Базовая группировка работает корректно")


def test_expired_sets():
    """Тест очистки устаревших наборов."""
    print("\nТестирование очистки устаревших наборов...")

    result_queue = queue.Queue()
    collector = setup_collector(result_queue)
    collector.start()

    # Создаем неполный набор (только 4 из 8 каналов)
    timestamp = time.time() - 3.0  # Время в прошлом, чтобы сработал таймаут

    for channel_id in range(4):  # Только половина каналов
        result = InferenceResult(
            channel_id=channel_id,
            timestamp=timestamp,
            category_pred=(0, 0.9),
            target_pred=(0, 0.8)
        )
        result_queue.put(result)

    # Даем время на обработку и очистку
    time.sleep(1.0)

    # Принудительно вызываем очистку
    collector._cleanup_expired_results()

    status = collector.get_status()
    print(f"  Статус: {status}")

    collector.stop()

    # Проверяем, что неполный набор удален
    assert status["pending_sets"] == 0, f"Устаревший набор не был удален"

    print("Очистка устаревших наборов работает корректно")


def test_multiple_timestamps():
    """Тест обработки нескольких временных окон."""
    print("\nТестирование нескольких временных окон...")

    result_queue = queue.Queue()
    collector = setup_collector(result_queue)
    collector.start()

    # Создаем результаты для 3 временных окон
    for window in range(3):
        timestamp = time.time() + window  # Разные временные метки

        for channel_id in range(8):
            result = InferenceResult(
                channel_id=channel_id,
                timestamp=timestamp,
                category_pred=(window, 0.9),
                target_pred=(window, 0.8)
            )
            result_queue.put(result)

    # Даем время на обработку
    time.sleep(1.0)

    status = collector.get_status()
    print(f"  Статус: {status}")

    collector.stop()

    # Проверяем, что все 3 набора обработаны
    assert status["complete_sets"] == 3, f"Ожидалось 3 полных набора, получено {status['complete_sets']}"

    print("Множественные временные окна обрабатываются корректно")


if __name__ == "__main__":
    print("Запуск тестов модуля группировки результатов\n")

    # Настраиваем простое логирование для тестов
    logging.basicConfig(level=logging.WARNING)  # Отключаем debug логи

    try:
        test_basic_grouping()
        test_expired_sets()
        test_multiple_timestamps()

        print("\nВсе тесты пройдены успешно!")

    except AssertionError as e:
        print(f"\nТест не пройден: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"\nОшибка при выполнении теста: {e}")
        import traceback

        traceback.print_exc()
        sys.exit(1)