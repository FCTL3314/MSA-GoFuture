# Task 2. Event-Driven архитектура и система мониторинга

## Содержание директории

| Файл | Описание |
|---|---|
| [ADR-002-event-driven-architecture.md](ADR-002-event-driven-architecture.md) | Архитектурное решение: модель доменных событий (CloudEvents + Avro), схема топиков Kafka с региональным партиционированием, потоковая обработка на Apache Flink, Booking Saga (Orchestration + компенсации), надёжная доставка, подход к мониторингу, таблица метрик и выбор инструментов |
| [c2-eda-monitoring.puml](c2-eda-monitoring.puml) / [c2-eda-monitoring.png](c2-eda-monitoring.png) | Диаграмма контейнеров C2 событийной платформы с интегрированным стеком мониторинга и observability |
| [saga-booking-flow.puml](saga-booking-flow.puml) / [saga-booking-flow.png](saga-booking-flow.png) | Sequence-диаграмма Booking Saga: успешный сценарий (включая «умное» перераспределение водителей) и компенсации при отказах |

## Диаграмма C2: событийная платформа и мониторинг

![C2 EDA и мониторинг](c2-eda-monitoring.png)

## Диаграмма Booking Saga (успешный поток и компенсации)

![Booking Saga Flow](saga-booking-flow.png)
