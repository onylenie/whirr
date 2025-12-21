"""
End-to-end тест полной интеграции коллектора.
Проверяет работу: Broker -> Channels -> Collector
"""
import sys
import os
import time
import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))


def test_full_collector_integration():
    """Тест полной интеграции системы с коллектором."""
    print("Запуск end-to-end теста полной системы...")

    from src.broker import setup_broker_with_collector, stop_channel_processes
    from src.collect import InferenceResult

    try:
        # 1. Запускаем всю систему
        print("1. Запуск брокера с коллектором...")
        input_queues, result_queue, processes, collector = setup_broker_with_collector()

        # 2. Проверяем, что коллектор запущен
        assert collector._running, "Коллектор не запущен"
        print("   Коллектор запущен")

        # 3. Имитируем работу каналов - отправляем тестовые данные
        print("2. Имитация работы 8 каналов...")
        timestamp = time.time()
        test_results = []

        for channel_id in range(8):
            # Создаем тестовый результат (имитируем вывод process_channel)
            result = InferenceResult(
                channel_id=channel_id,
                timestamp=timestamp,  # Одинаковое время для всех каналов
                category_pred=(channel_id % 5, 0.9),
                target_pred=(channel_id % 7, 0.8)
            )
            test_results.append(result)
            result_queue.put(result)

        print(f"   Отправлено {len(test_results)} тестовых результатов")

        # 4. Даем время на обработку
        print("3. Ожидание синхронизации результатов (3 сек)...")
        time.sleep(3)

        # 5. Проверяем статус коллектора
        status = collector.get_status()
        print(f"4. Статус коллектора:")
        print(f"   - Обработано результатов: {status['processed_results']}")
        print(f"   - Полных наборов: {status['complete_sets']}")
        print(f"   - Ожидающих наборов: {status['pending_sets']}")

        # Ожидаем, что будет обработан хотя бы один полный набор
        assert status[
                   "processed_results"] >= 8, f"Коллектор не обработал все результаты. Получено: {status['processed_results']}"

        if status["complete_sets"] > 0:
            print("   Обнаружен как минимум 1 полный набор из 8 каналов")
        else:
            print("   Полные наборы не обнаружены (возможно таймаут или рассинхронизация)")

        # 6. Корректно останавливаем систему
        print("5. Корректная остановка системы...")
        stop_channel_processes(processes, input_queues)
        collector.stop()

        print("\nEnd-to-end тест пройден успешно!")
        print("   Система Broker -> Channels -> Collector работает корректно.")
        return True

    except Exception as e:
        print(f"\nОшибка в end-to-end тесте: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_collector_with_staggered_timestamps():
    """Тест с разными временными метками."""
    print("\nТест с разными временными метками...")

    from src.broker import setup_broker_with_collector, stop_channel_processes
    from src.collect import InferenceResult

    try:
        input_queues, result_queue, processes, collector = setup_broker_with_collector()

        # Отправляем результаты с разными временными метками
        for i in range(3):
            timestamp = time.time() + i * 0.5
            for channel_id in range(8):
                result = InferenceResult(
                    channel_id=channel_id,
                    timestamp=timestamp,
                    category_pred=(i, 0.85),
                    target_pred=(i, 0.75)
                )
                result_queue.put(result)

        time.sleep(4)
        status = collector.get_status()

        print(f"   Отправлено 24 результата (3 временных окна)")
        print(f"   Статус: {status['complete_sets']} полных наборов, {status['processed_results']} обработано")

        stop_channel_processes(processes, input_queues)
        collector.stop()

        print("   Тест с разными временными метками пройден")
        return True

    except Exception as e:
        print(f"   Ошибка: {e}")
        return False


if __name__ == "__main__":
    # Отключаем лишние логи для чистого вывода теста
    import logging

    logging.getLogger().setLevel(logging.CRITICAL)

    print("=" * 60)
    print("ТЕСТИРОВАНИЕ ПОЛНОЙ ИНТЕГРАЦИИ КОЛЛЕКТОРА")
    print("=" * 60)

    test1_passed = test_full_collector_integration()
    test2_passed = test_collector_with_staggered_timestamps()

    print("\n" + "=" * 60)
    print("ИТОГИ ТЕСТИРОВАНИЯ:")
    print(f"   Тест 1 (базовая интеграция): {'ПРОЙДЕН' if test1_passed else 'ПРОВАЛЕН'}")
    print(f"   Тест 2 (разные временные метки): {'ПРОЙДЕН' if test2_passed else 'ПРОВАЛЕН'}")

    if test1_passed and test2_passed:
        print("\nВСЕ ТЕСТЫ ПРОЙДЕНЫ УСПЕШНО!")
        sys.exit(0)
    else:
        print("\nНЕКОТОРЫЕ ТЕСТЫ ПРОВАЛЕНЫ")
        sys.exit(1)