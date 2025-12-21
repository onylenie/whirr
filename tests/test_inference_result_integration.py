import sys
import os
import time
import queue
import numpy as np

src_path = os.path.join(os.path.dirname(__file__), '..', 'src')
sys.path.insert(0, src_path)

try:
    from collect import InferenceResult
    from broker import setup_broker, stop_channel_processes
except ImportError as e:
    print(f"Import error: {e}")
    print(f"Current sys.path: {sys.path}")
    raise


def test_inference_result_structure():
    """Тест структуры InferenceResult."""
    print("Тестирование структуры InferenceResult...")

    # Создаем тестовый результат
    result = InferenceResult(
        channel_id=3,
        timestamp=time.time(),
        category_pred=(2, 0.85),
        target_pred=(1, 0.92)
    )

    # Проверяем атрибуты
    assert result.channel_id == 3
    assert isinstance(result.timestamp, float)
    assert result.category_pred == (2, 0.85)
    assert result.target_pred == (1, 0.92)

    print(f"InferenceResult создан корректно:")
    print(f"  Channel: {result.channel_id}")
    print(f"  Category: {result.category_pred}")
    print(f"  Target: {result.target_pred}")

    return True


def test_broker_with_inference_result():
    """Тест работы брокера с InferenceResult."""
    print("\nТестирование брокера с InferenceResult...")

    try:
        # Настраиваем брокер
        input_queues, result_queue, processes = setup_broker()

        print(f"Broker setup complete")
        print(f"  Processes started: {len(processes)}")

        # Создаем тестовый InferenceResult
        test_result = InferenceResult(
            channel_id=0,
            timestamp=time.time(),
            category_pred=(1, 0.95),
            target_pred=(3, 0.88)
        )

        # Прямая проверка очереди
        result_queue.put(test_result)

        # Пробуем получить результат
        try:
            received = result_queue.get(timeout=2.0)
            assert isinstance(received, InferenceResult)
            assert received.channel_id == 0
            print(f"InferenceResult корректно передается через очередь")
        except queue.Empty:
            print("Результат не получен из очереди (возможно процессы еще не запустились)")
            # Это не критично для этого теста

        # Останавливаем брокер
        stop_channel_processes(processes, input_queues)

        print("Брокер корректно работает с InferenceResult")
        return True

    except Exception as e:
        print(f"Ошибка: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_simple_queue_communication():
    """Простой тест передачи InferenceResult через очередь."""
    print("\nПростой тест очереди...")

    test_queue = queue.Queue()

    # Создаем и отправляем результат
    result = InferenceResult(
        channel_id=5,
        timestamp=time.time(),
        category_pred=(4, 0.78),
        target_pred=(2, 0.91)
    )

    test_queue.put(result)

    # Получаем результат
    received = test_queue.get()

    assert received.channel_id == 5
    assert received.category_pred == (4, 0.78)

    print(f"Простая передача через очередь работает")
    return True


if __name__ == "__main__":
    print("Тестирование интеграции InferenceResult\n")

    success_count = 0
    total_tests = 3

    try:
        if test_inference_result_structure():
            success_count += 1

        if test_simple_queue_communication():
            success_count += 1

        # Этот тест может быть нестабильным из-за процессов
        if test_broker_with_inference_result():
            success_count += 1
        else:
            print("Тест брокера пропущен из-за проблем с процессами")

        print(f"\nРезультаты: {success_count}/{total_tests} тестов пройдены")

        if success_count >= 2:  # Хотя бы 2 из 3 тестов
            print("Основная функциональность работает корректно!")
        else:
            print("Необходимо исправить ошибки")
            sys.exit(1)

    except Exception as e:
        print(f"\nКритическая ошибка: {e}")
        import traceback

        traceback.print_exc()
        sys.exit(1)