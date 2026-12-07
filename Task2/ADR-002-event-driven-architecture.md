# ADR-002. Event-Driven архитектура и мониторинг платформы GoFuture

### Автор
Никита Соловьёв

### Дата
07.12.2026

### Статус
Принято

---

## 1. Контекст

В As-Is системе «GoFuture» асинхронное взаимодействие построено на **RabbitMQ + Celery** поверх одного кластера и общей PostgreSQL. При росте нагрузки выше 100 000 одновременных поездок RabbitMQ не выдерживает высокочастотного потока телеметрии (нет долгого хранения лога, replay и горизонтального партиционирования по ключу с гарантией порядка), а синхронные цепочки внутри монолита вызывают каскадные отказы.

Для выхода на **500 000 конкурентных поездок**, динамического ценообразования в реальном времени (surge pricing), «умного» перераспределения водителей и глобального развёртывания в 4+ регионах ([Task1](../Task1/ADR-001-domain-decomposition.md)) требуется распределённая событийная платформа с гарантированной доставкой, управлением распределёнными транзакциями (Saga) и сквозной наблюдаемостью.

---

## 2. Требования

1. **Пропускная способность:** до **400 000 msg/s** по GPS-телеметрии водителей и **15 000 – 25 000 msg/s** по бизнес-событиям (пиковые всплески ×3–4) с общим входящим потоком ~120–150 МБ/с (~400+ МБ/с с репликацией RF=3).
2. **Реалтайм-обработка:** расчёт surge-коэффициентов по H3-гексагонам за ≤ 10–15 с, выявление горячих зон и GPS-спуфинга за ≤ 5 с.
3. **Надёжность доставки:** нулевая потеря финансовых и заказных событий (`at-least-once` + идемпотентность = *effectively-once*); допустима контролируемая деградация устаревших GPS-координат (> 30 с неактуальны).
4. **Региональная изоляция и порядок:** события хранятся и обрабатываются в своём регионе (Data Residency); порядок сохраняется в рамках ключа (`booking_id`, `driver_id`, `payment_id`, `h3_cell`).
5. **Согласованность распределённых операций:** предсказуемый жизненный цикл поездки с таймаутами и явными компенсациями (отмена, отказ антифрода, отказ оплаты, неотклик водителя).
6. **Эволюция схем:** обратная совместимость при независимых релизах 8 команд.
7. **Наблюдаемость:** 100% покрытие критических метрик, логов, трейсов, мониторинг lag Kafka, состояния Flink, Saga и бизнес-KPI; MTTR ≤ 15 мин (веха 2 мес. — ≤ 1 ч).

---

## 3. Решение

### 3.1. Модель доменных событий

Все события оформляются в едином конверте по спецификации **CloudEvents 1.0**, сериализуются в **Apache Avro** (компактный бинарный формат — экономия 50–70% трафика на потоке 400k msg/s по сравнению с JSON) и регистрируются в **Schema Registry** с режимом совместимости **`BACKWARD_TRANSITIVE`**.

#### Единый конверт события (пример JSON-представления Avro-схемы)
```json
{
  "specversion": "1.0",
  "id": "0194f1a2-7b3c-7d1e-9a4b-112233445566",
  "source": "gofuture.booking-service",
  "type": "com.gofuture.booking.created.v1",
  "time": "2026-12-07T08:30:12.451Z",
  "datacontenttype": "application/avro",
  "subject": "booking:bk_98451234",
  "gofutureregion": "ap-southeast-1",
  "gofuturetenantid": "tnt_gofuture_sg",
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  "idempotencykey": "idem_bk_98451234_v1",
  "data": {
    "booking_id": "bk_98451234",
    "passenger_id": "usr_441209",
    "pickup_h3": "886520db37fffff",
    "dropoff_h3": "886520d955fffff",
    "quote_id": "qt_774120",
    "estimated_price_minor": 1850,
    "currency": "SGD",
    "dispatch_mode": "SMART_WAIT",
    "max_wait_window_sec": 12
  }
}
```

#### Реестр ключевых доменных событий и команд Saga

Разделяем **Domain Events** (факты прошлого — `BookingCreated`), **Saga Commands** (целевые команды — `HoldPaymentCommand`) и **Telemetry Events** (высокочастотные потоки — `DriverLocationUpdated`).

| Домен | Событие / Команда | Тип | Продюсер | Основные потребители | Ключевые поля payload |
|---|---|---|---|---|---|
| **Booking** | `BookingCreated` | Event | Booking | Flink, Analytics, Notification, Fraud | `booking_id`, `passenger_id`, `pickup_h3`, `dropoff_h3`, `quote_id`, `dispatch_mode` |
| **Booking** | `BookingMatchingStarted` | Event | Booking | Notification, Analytics, Flink | `booking_id`, `candidate_pool_size`, `wait_window_sec` |
| **Booking** | `BookingDriverAssigned` | Event | Booking | Notification, Geography, Analytics | `booking_id`, `driver_id`, `eta_sec`, `vehicle_id` |
| **Booking** | `BookingStarted` | Event | Booking | Notification, Analytics, Fraud, Geography | `booking_id`, `driver_id`, `started_at`, `pickup_coords` |
| **Booking** | `BookingCompleted` | Event | Booking | Payments (cmd), Driver, Notification, Analytics, Fraud | `booking_id`, `actual_distance_m`, `actual_duration_s`, `final_price_minor` |
| **Booking** | `BookingCancelled` | Event | Booking | Driver, Payments, Notification, Analytics, Flink | `booking_id`, `cancelled_by`, `reason`, `cancellation_fee_minor` |
| **Booking** | `BookingFailed` | Event | Booking | Notification, Analytics | `booking_id`, `failure_stage`, `error_code` |
| **Geography** | `DriverLocationUpdated` | Telemetry | Geography | Flink, Fraud, Analytics (cold sink), WebSocket GW | `driver_id`, `lat`, `lon`, `h3_r8`, `speed_kmh`, `heading`, `status`, `ts` |
| **Geography** | `HotZoneDetected` | Event | Flink | Pricing, Booking, Notification (водителям) | `region_id`, `h3_r7`, `demand_supply_ratio`, `severity` |
| **Driver** | `DriverStatusChanged` | Event | Driver | Geography, Flink, Analytics | `driver_id`, `old_status`, `new_status` (`OFFLINE`/`ONLINE`/`ON_TRIP`), `shift_id` |
| **Driver** | `AssignDriverCommand` | Command | Booking (Saga) | Driver | `saga_id`, `booking_id`, `driver_id`, `offer_ttl_sec`, `pickup_coords` |
| **Driver** | `DriverOfferAccepted` | Event | Driver | Booking (Saga), Notification | `saga_id`, `booking_id`, `driver_id`, `accepted_at` |
| **Driver** | `DriverOfferRejected` | Event | Driver | Booking (Saga), Analytics, Flink | `saga_id`, `booking_id`, `driver_id`, `reason` (`DECLINED`/`TIMEOUT`) |
| **Driver** | `ReleaseDriverCommand` | Comp. Cmd | Booking (Saga) | Driver | `saga_id`, `booking_id`, `driver_id`, `reason` |
| **Pricing** | `SurgeMultiplierUpdated` | Event | Flink | Pricing, Analytics, Notification (водителям) | `region_id`, `h3_r8`, `multiplier`, `smart_wait_discount`, `valid_until` |
| **Pricing** | `PriceQuoteLocked` | Event | Pricing | Booking, Analytics | `quote_id`, `booking_id`, `amount_minor`, `currency`, `surge`, `expires_at` |
| **Payments** | `HoldPaymentCommand` | Command | Booking (Saga) | Payments | `saga_id`, `booking_id`, `payment_method_token`, `amount_minor`, `currency` |
| **Payments** | `PaymentHeld` | Event | Payments | Booking (Saga), Analytics | `saga_id`, `booking_id`, `payment_id`, `psp_ref`, `amount_minor` |
| **Payments** | `PaymentHoldFailed` | Event | Payments | Booking (Saga), Notification, Fraud | `saga_id`, `booking_id`, `error_code`, `psp_code` |
| **Payments** | `CapturePaymentCommand` | Command | Booking (Saga) | Payments | `saga_id`, `booking_id`, `payment_id`, `final_amount_minor` |
| **Payments** | `PaymentCaptured` | Event | Payments | Booking (Saga), Driver (earnings), Notification, Analytics | `payment_id`, `booking_id`, `amount_minor`, `receipt_url` |
| **Payments** | `ReleasePaymentHoldCommand` | Comp. Cmd | Booking (Saga) | Payments | `saga_id`, `booking_id`, `payment_id`, `reason` |
| **Payments** | `PaymentRefunded` | Event | Payments | Notification, Analytics, Booking | `payment_id`, `booking_id`, `refund_amount_minor` |
| **Fraud** | `FraudCheckCommand` | Command | Booking (Saga) | Fraud | `saga_id`, `booking_id`, `passenger_id`, `device_fp`, `ip_hash`, `amount_minor` |
| **Fraud** | `FraudCheckPassed` | Event | Fraud | Booking (Saga) | `saga_id`, `booking_id`, `risk_score`, `decision` (`ALLOW`/`STEP_UP`) |
| **Fraud** | `FraudCheckRejected` | Event | Fraud | Booking (Saga), Notification, Analytics | `saga_id`, `booking_id`, `risk_score`, `rule_ids` |
| **Fraud** | `GpsSpoofingDetected` | Event | Flink / Fraud | Driver, Fraud, Analytics | `driver_id`, `region_id`, `jump_speed_kmh`, `confidence` |
| **Notification** | `NotificationDispatched` | Event | Notification | Analytics | `notif_id`, `channel`, `status`, `latency_ms` |

---

### 3.2. Схема топиков Kafka с партиционированием по регионам

В каждом рабочем регионе развёрнут **локальный кластер Apache Kafka** (KRaft mode — без ZooKeeper, брокеры распределены по 3 AZ с `broker.rack` awareness). Это обеспечивает:
- низкую задержку (< 5–10 мс);
- соблюдение Data Residency (ПДн не покидают регион);
- изоляцию сбоев (падение Kafka в Сан-Паулу не влияет на Сингапур).

#### Соглашение об именовании топиков
```text
<region>.<domain>.<entity>.<category>.v<major>
```
Где `<region>` ∈ `{ap-sea-sg, ap-sea-id, sa-br, ru-msk}`, `<category>` ∈ `{events, commands, telemetry, state, dlq, retry-5s, retry-30s}`.

> **Почему региональный префикс, а не только ключ?** Если в будущем отдельные обезличенные топики реплицируются через MirrorMaker 2 в глобальный аналитический кластер или DR-регион, префикс исключает коллизии имён, упрощает RBAC/ACL по регионам и позволяет гибко задавать разное число партиций под нагрузку конкретного региона (в ЮВА трафика в 2+ раза больше, чем в RU).

#### Расчёт и таблица топиков (на примере крупнейшего региона `ap-sea-sg`, ~150k активных поездок; для всех 4 регионов суммарно — 500k)

Формула подбора партиций: `N = max(peak_throughput / single_partition_target, max_consumer_instances)`, округляем до кратного числу брокеров/AZ (3, 6, 12, 24, 48, 96, 144) с запасом ×2 под рост.

| Топик (`<reg>` — код региона) | Ключ партиционирования | Партиции (`ap-sea-sg` / всего по 4 рег.) | RF / `min.isr` | Retention / Policy | Compression | Пиковый поток (глобально) |
|---|---|---|---|---|---|---|
| `<reg>.geo.driver-location.telemetry.v1` | `h3_r7` + hash(`driver_id`)\* | **96** / 312 | 3 / 2 (acks=1 для raw GPS) | 24 ч / `delete` | `lz4` | ~400 000 msg/s (~115 МБ/с) |
| `<reg>.booking.trip.events.v1` | `booking_id` | **36** / 120 | 3 / 2 (`acks=all`) | 14 дн. / `delete` | `zstd` | ~12 000 msg/s |
| `<reg>.driver.lifecycle.events.v1` | `driver_id` | **24** / 84 | 3 / 2 (`acks=all`) | 7 дн. / `delete` | `lz4` | ~8 000 msg/s |
| `<reg>.driver.assignment.commands.v1` | `driver_id` | **24** / 84 | 3 / 2 (`acks=all`) | 24 ч / `delete` | `lz4` | ~6 000 msg/s |
| `<reg>.pricing.surge.state.v1` | `h3_r8` | **24** / 84 | 3 / 2 (`acks=all`) | 7 дн. / `compact,delete` | `lz4` | ~5 000 msg/s |
| `<reg>.pricing.quote.events.v1` | `quote_id` | **24** / 84 | 3 / 2 (`acks=all`) | 3 дн. / `delete` | `zstd` | ~10 000 msg/s |
| `<reg>.payments.tx.commands.v1` | `booking_id` | **24** / 72 | 3 / 2 (`acks=all`) | 7 дн. / `delete` | `zstd` | ~3 000 msg/s |
| `<reg>.payments.tx.events.v1` | `payment_id` | **24** / 72 | 3 / 2 (`acks=all`) | 30 дн. / `delete` | `zstd` | ~4 000 msg/s |
| `<reg>.fraud.check.commands.v1` | `booking_id` | **18** / 60 | 3 / 2 (`acks=all`) | 24 ч / `delete` | `lz4` | ~2 000 msg/s |
| `<reg>.fraud.decision.events.v1` | `booking_id` | **18** / 60 | 3 / 2 (`acks=all`) | 14 дн. / `delete` | `zstd` | ~2 500 msg/s |
| `<reg>.notif.dispatch.events.v1` | `user_id` | **18** / 60 | 3 / 2 (`acks=all`) | 3 дн. / `delete` | `lz4` | ~14 000 msg/s |
| `<reg>.cdc.<service>.<table_name>.v1` | PK сущности | **12–24** | 3 / 2 (`acks=all`) | 7 дн. / `compact` | `zstd` | ~10 000 msg/s |
| `<reg>.<domain>.<entity>.dlq.v1` | исходный ключ | **6** | 3 / 2 (`acks=all`) | 30 дн. / `delete` | `zstd` | < 10 msg/s (норма = 0) |

*\*Защита от Hot Partition по `h3_r7` (аэропорты, центр города в час пик): для `DriverLocationUpdated` используем ключ `driver_id` (обеспечивает строгий порядок координат одного водителя и равномерное распределение по всем 96 партициям), а перегруппировку `keyBy(h3_r8)` с локальным pre-aggregation выполняет **Apache Flink**.*

---

### 3.3. Потоковая обработка в реальном времени (Apache Flink)

Выбираем **Apache Flink** (в режиме Kubernetes Operator + RocksDB state backend + инкрементальные checkpoints в S3 каждые 30 с + `EXACTLY_ONCE` внутри Flink).

> **Почему Flink, а не Kafka Streams?**
> 1. В GoFuture уже заявлена экспертиза Data-команды в Spark/Flink (As-Is стек).
> 2. Kafka Streams привязан к JVM-микросервисам, а наш стек сервисов — Python/Go.
> 3. Flink поддерживает сложные **event-time окна с watermarks** (важно при мобильных сетях ЮВА с опозданием GPS-пакетов на 5–15 с), **CEP (Complex Event Processing)** для антифрода, **multi-stream joins** (`BookingCreated` ⋈ `DriverLocationUpdated`), и масштабируется независимо от микросервисов.

#### Ключевые Flink-задачи (Streaming Jobs)

| Flink Job | Входные топики | Логика и окна | Выход | Целевой latency |
|---|---|---|---|---|
| **1. Dynamic Surge Pricing** | `driver-location.telemetry`, `booking.trip.events`, `pricing.quote.events` | Sliding window **1 мин** (шаг 10 с) по `h3_r8` + соседние ячейки (`kRing=1` сглаживание): считаем `demand` (запросы цены + активные поиски) и `supply` (свободные водители + заканчивающие поездку через ≤ 3 мин). Применяем ML-поправку и cap (например, ×0.9 – ×3.5). | `pricing.surge.state.v1` → Redis `Pricing Service` | ≤ 10 с |
| **2. Smart Driver Rebalancing** | `driver-location.telemetry`, `booking.trip.events`, `driver.lifecycle.events` | Tumbling window **2 мин** по `h3_r7`: выявляет переизбыток водителей («горячие зоны» простоя) и дефицитные кластеры; рассчитывает оптимальное окно отложенного ожидания (`smart_wait_window`: 5–15 с) и стимулы переезда для водителей. | `geo.hotzone.events` → `Booking` (tuning matching) + `Notification` (тепловая карта водителям) | ≤ 15 с |
| **3. Real-Time GPS & Trip Fraud (CEP)** | `driver-location.telemetry`, `booking.trip.events` | Flink CEP по `driver_id`: невозможная скорость (> 180 км/ч / телепортация), одинаковые треки пассажира и водителя до посадки (сговор), массовые отмены в одной зоне (накрутка surge). | `fraud.decision.events` (`GpsSpoofingDetected`) | ≤ 3 с |
| **4. Online Feature Aggregation** | Все доменные события | Расчёт скользящих velocity-признаков (число поездок/отмен/чарджбэков за 15м / 1ч / 24ч) для ML Feature Store (Redis, см. [Task4](../Task4/ADR-004-data-ml-platform.md)). | Online Feature Store (Feast / Redis) | ≤ 5 с |
| **5. Operational KPI Sink** | Все доменные события | Предагрегация метрик (fill rate, ETA error, GMV per minute, active trips) и батч-запись в ClickHouse. | `ClickHouse` (`analytics_realtime.*`) | ≤ 15 с |

---

### 3.4. Выбор вида Saga и проработка сценариев

Применяем **гибридный подход**:
- **Orchestration-based Saga** — для критичного жизненного цикла поездки (**Booking Saga**). Оркестратор встроен в **`Booking Service`** как персистентная машина состояний (`saga_instances` в PostgreSQL + Transactional Outbox + таймеры). *При дальнейшем росте числа длительных бизнес-процессов (например, корп. биллинг, сложные выплаты) оркестратор мигрирует на **Temporal** без изменения контрактов доменных сервисов.*
- **Event Notification / Choreography** — для некритичных побочных реакций (отправка push в `Notification`, обновление витрин в `Analytics`, обновление ML-фич).

#### Почему Orchestration, а не чистая Choreography?
У поездки более 8 состояний, ветвления (smart-wait до 12 с, перебор до 3–5 водителей-кандидатов, предоплата vs наличные в ЮВА/LATAM), жёсткие таймауты (hold карты, TTL оффера водителю 15 с) и разные правила компенсации при отмене (до подачи — бесплатно, после подачи — штраф). В чистой хореографии логика размазывается по 5 сервисам, возникают циклические зависимости и невозможно понять, на каком шаге «зависла» поездка.

#### Шаги и компенсации Booking Saga

| Шаг | Действие (Command) | Позитивный исход (Event) | Негативный исход / Таймаут | Компенсирующее действие |
|---|---|---|---|---|
| 1 | Фиксация котировки (sync `Pricing.LockQuote`, TTL 180 с) + создание `Booking` (`PENDING`) | `BookingCreated` | Ошибка / истёк quote | Отмена локально, возврат ошибки клиенту |
| 2 | `FraudCheckCommand` → `Fraud` (таймаут 3 с) | `FraudCheckPassed` | `FraudCheckRejected` | `BookingFailed` (`FRAUD_BLOCKED`), уведомление (компенсаций в других сервисах нет) |
| 3 | `HoldPaymentCommand` → `Payments` (если безнал; таймаут 10 с) | `PaymentHeld` | `PaymentHoldFailed` / timeout | `BookingFailed` (`PAYMENT_DECLINED`), предложение сменить карту/наличные |
| 4 | **Smart Dispatch:** сбор кандидатов (`Geography`) с отложенным окном 5–12 с (избегаем «горячих зон») → `AssignDriverCommand` → `Driver` (TTL оффера 15 с, до 5 попыток) | `DriverOfferAccepted` → `BookingDriverAssigned` | `DriverOfferRejected` / все кандидаты отказали (timeout 90 с) | **`ReleasePaymentHoldCommand`** → `Payments` (разморозка холда) + `BookingCancelled` (`NO_DRIVER`) |
| 5 | Подача авто и поездка (`ARRIVED` → `IN_PROGRESS` → `COMPLETED`) | `BookingCompleted` | Отмена пассажиром **после** подачи / отмена водителем | При отмене пассажиром со штрафом: `CapturePaymentCommand(fee)` + `ReleaseDriverCommand`; при отмене водителем: переназначение (шаг 4) или `ReleasePaymentHoldCommand` |
| 6 | `CapturePaymentCommand` → `Payments` (финальная сумма с учётом фактического маршрута) | `PaymentCaptured` | Ошибка списания (редко при наличии hold; напр. доплата за простой) | Retry с exponential backoff; при исчерпании — перевод поездки в `PAYMENT_ARREARS` (долг на аккаунте пассажира), блокировка новых заказов до погашения, **без** отмены уже совершённой поездки (pivot transaction пройдена!) |

> **Pivot Transaction (точка невозврата):** начало поездки (`BookingStarted`) / завершение (`BookingCompleted`). После неё физически «откатить» поездку нельзя — возможны только forward recovery (retry списания, долг, ручной refund/chargeback).

Визуализация потоков — в [saga-booking-flow.puml](saga-booking-flow.puml) / [saga-booking-flow.png](saga-booking-flow.png).

---

### 3.5. Механизмы обеспечения надёжной доставки

| Механизм | Уровень | Как настроен | От чего защищает |
|---|---|---|---|
| **Transactional Outbox + Debezium CDC** | Producer (БД → Kafka) | Изменение бизнес-таблицы и запись в таблицу `outbox` коммитятся в **одной ACID-транзакции** PostgreSQL. Debezium читает WAL и публикует в Kafka. | Проблема Dual-Write (запись в БД прошла, а отправка в Kafka упала — или наоборот). |
| **Idempotent Producer + `acks=all`** | Producer → Broker | `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, `retries=MAX_INT`, `delivery.timeout.ms=120000` (кроме raw GPS, где `acks=1` ради latency). | Потеря сообщений при падении лидера партиции и дубли при сетевых ретраях. |
| **Replication & Durability** | Kafka Cluster | `replication.factor=3` (по 1 реплике в каждой из 3 AZ), `min.insync.replicas=2`, `unclean.leader.election.enable=false`. | Потеря подтверждённых данных при выходе из строя целой AZ. |
| **Idempotent Consumer (Inbox Pattern)** | Consumer (Kafka → БД) | Таблица `processed_events(event_id PK, processed_at)` в БД сервиса (или Redis `SETNX` с TTL для stateless-проверок). Проверка и обработка выполняются в одной транзакции; ручной `commitOffset` — **только после** `COMMIT` в БД. | Дублирование доставки (`at-least-once`) → получаем **effectively-once**. |
| **Non-blocking Retry Topics + DLQ** | Consumer | При транзиентной ошибке (таймаут внешнего API) — пересылка в `*.retry-5s` → `*.retry-30s` → `*.retry-5m` (с заголовком `retry_count`). При poison pill (битый payload, бизнес-ошибка) или исчерпании попыток — в `*.dlq.v1` + алерт. | Остановка всей партиции из-за одного «ядовитого» сообщения (head-of-line blocking). |
| **Event Replay & DLQ Reprocessor** | Operations | Retention 7–30 дн. в Kafka + долгосрочный архив в S3 (Tiered Storage / Kafka Connect S3 Sink). CLI/UI-инструмент для безопасного перепроигрывания DLQ после фикса бага. | Восстановление после логических багов в консьюмере. |
| **Backpressure & Circuit Breaker** | Consumer / Flink | Ограничение `max.poll.records`, Flink native credit-based backpressure, пауза консьюмера при открытом Circuit Breaker к внешнему PSP/FCM. | Перегрузка downstream-сервисов и OOM при разгребании накопленного lag. |
| **Schema Governance** | CI/CD + Runtime | Avro + Schema Registry (`BACKWARD_TRANSITIVE`); автопроверка в CI. | Падение консьюмеров из-за несовместимого изменения полей. |

---

### 3.6. Подход к мониторингу и список метрик

Строим **трёхстолповую observability** (Metrics + Logs + Traces) с единой корреляцией по `trace_id`, `booking_id`, `saga_id`, `region`, `tenant_id`. Используем комбинацию методологий:
- **RED** (Rate, Errors, Duration) — для синхронных API и gRPC сервисов.
- **USE** (Utilization, Saturation, Errors) — для инфраструктуры (K8s-ноды, CPU/RAM/Disk/Network, PostgreSQL, Redis, брокеры Kafka).
- **Golden Signals + SLO Burn-Rate Alerts** (multi-window, multi-burn-rate по Google SRE) — алертим инженеров **по расходу error budget**, а не по каждому разовому скачку CPU, чтобы убрать alert fatigue.
- **Data/Streaming & Business SLI** — специфичные метрики Kafka, Flink, Saga и бизнес-воронки поездки (система может отдавать HTTP 200, но поездки не матчатся!).

#### Ключевые метрики и пороги алертинга

| Категория | Метрика | Описание | Warning | Critical (PagerDuty) |
|---|---|---|---|---|
| **API / RED** | `http_requests_total` / RPS | Входящая нагрузка по сервису, эндпоинту, региону | Отклонение ±40% от baseline | Падение трафика > 50% за 5 мин |
| **API / RED** | `http_request_error_rate_5xx` | Доля 5xx ошибок | > 0,1% (5 мин) | > 0,5% (2 мин) / burn-rate > 14× |
| **API / RED** | `http_request_duration_seconds` (p95/p99) | Латентность `POST /bookings` и `/pricing/quote` | Booking p95 > 250 мс | Booking p99 > 500 мс (5 мин) |
| **Kafka** | `kafka_consumergroup_lag` | Отставание консьюмера в сообщениях / секундах | Критичные топики > 1 000 (> 5 с) | > 10 000 (> 30 с) или рост 5 мин |
| **Kafka** | `kafka_topic_partition_under_replicated` | Недореплицированные партиции (URP) | > 0 более 1 мин | > 0 более 3 мин |
| **Kafka** | `kafka_controller_offline_partitions_count` | Офлайн-партиции | — | **> 0 (немедленно!)** |
| **Kafka** | `kafka_dlq_messages_rate` | Появление сообщений в DLQ | > 0 (бизнес-топики) | > 10 msg/min |
| **Outbox/CDC** | `debezium_metrics_millisecondsbeyondsource` | Lag чтения WAL Debezium | > 2 000 мс | > 10 000 мс |
| **Outbox/CDC** | `pg_replication_slot_lag_bytes` | Размер невычитанного WAL слота | > 2 ГБ | > 10 ГБ (риск диска PG!) |
| **Flink** | `flink_taskmanager_job_task_currentInputWatermark` | Задержка event-time watermark | > 10 с | > 30 с |
| **Flink** | `flink_jobmanager_job_lastCheckpointDuration` | Время checkpointing в S3 | > 15 с | > 30 с или 2 failed подряд |
| **Flink** | `flink_taskmanager_job_task_backPressuredTimeMsPerSecond` | Доля времени в backpressure | > 30% | > 70% (3 мин) |
| **Saga** | `booking_saga_stuck_total` | Зависшие саги без прогресса > 3 мин | > 5 | > 50 |
| **Saga** | `booking_saga_compensation_rate` | Доля откатов/компенсаций по причинам | > 3% | > 8% (аномалия PSP/Fraud) |
| **БД (USE)** | `pg_stat_activity_connections_ratio` | Заполнение пула PgBouncer/PG | > 75% | > 90% |
| **БД (USE)** | `pg_replication_lag_seconds` | Lag read/DR-реплик PostgreSQL | > 2 с | > 10 с |
| **Redis** | `redis_memory_used_ratio` / `evicted_keys` | Использование памяти и вытеснения | > 75% / > 0 | > 88% |
| **Бизнес KPI** | `gofuture_booking_fill_rate` | % заказов с успешно назначенным водителем | < 92% | < 85% (5 мин) |
| **Бизнес KPI** | `gofuture_payment_auth_success_rate` | % успешных холдов по каждому PSP | < 97% | < 93% (переключение PSP!) |
| **Бизнес KPI** | `gofuture_time_to_assign_seconds` (p95) | Время подбора водителя (вкл. smart-wait) | > 25 с | > 45 с |
| **Бизнес KPI** | `gofuture_driver_gps_ingestion_rate` | Поток координат водителей по региону | −25% к сезонной норме | −50% (поломка WS GW / Geo) |

---

### 3.7. Выбранные инструменты мониторинга (эволюция от As-Is)

Максимально переиспользуем существующий стек (Prometheus, Grafana, Loki, Alertmanager), чтобы снизить порог входа для SRE/Platform-команды, и закрываем пробелы As-Is (multi-region хранение, трейсинг, мониторинг Kafka/Flink, error tracking):

| Слой | Инструмент | Статус (As-Is → To-Be) | Роль в архитектуре |
|---|---|---|---|
| **Сбор телеметрии** | **OpenTelemetry SDK + OTel Collector** | **Новый** | Единый вендор-независимый стандарт сбора трейсов, метрик и логов для Python и Go; добавление `region`, `tenant_id`, `trace_id`, tail-based sampling (100% ошибок и медленных запросов, 5–10% нормы). |
| **Метрики (local)** | **Prometheus** (per-region HA pair) | **Сохраняем + расширяем** | Скрапинг метрик сервисов, K8s и экспортёров в каждом регионе (retention 7–15 дн.). |
| **Метрики (global/long-term)** | **Thanos** (или VictoriaMetrics) + S3 | **Новый** | Глобальный PromQL-запрос across regions, дедупликация HA Prometheus, долгосрочное хранение (13+ мес.) в Object Storage с downsampling. |
| **Экспортёры** | `postgres_exporter`, `redis_exporter`, **Kafka Exporter / JMX Exporter**, **Burrow** (lag), Flink Prometheus Reporter, `kube-state-metrics` | **Расширяем** (заменяем `rabbitmq_exporter`) | Сбор инфраструктурных и брокерных метрик без нагрузки на сами сервисы. |
| **Логи** | **Grafana Loki** + Promtail / Fluent Bit | **Сохраняем + масштабируем** | Структурированные JSON-логи в S3-хранилище; индексируются только метаданные (`service`, `region`, `env`, `level`), без дорогого полнотекста; мультитенантная изоляция через `X-Scope-OrgID` (Task 5). |
| **Трейсинг** | **Grafana Tempo** (на базе S3) | **Новый** | Распределённая трассировка сквозь API Gateway → gRPC → **Kafka headers (`traceparent`)** → Saga → БД. Дешевле Elasticsearch/Jaeger-бэкенда, нативно связан с Grafana и Loki. |
| **Визуализация** | **Grafana** (Unified) | **Сохраняем** | Единое окно: переход Metrics → Logs → Traces по `trace_id` (exemplars), дашборды SLO, Kafka/Flink, Saga и бизнес-KPI. |
| **Алертинг и On-Call** | **Alertmanager** + PagerDuty / Slack / Telegram + **SLO (Pyrra / Sloth)** | **Сохраняем + расширяем** | Маршрутизация алертов по команде-владельцу (`team=payments`), дедупликация, ингибирование, эскалация по burn-rate. |
| **Ошибки приложений** | **Sentry** | **Новый** | Агрегация stack trace, группировка исключений, привязка к релизам (backend + iOS/Android/Web). |
| **Синтетика / Blackbox** | **Blackbox Exporter / k6 Cloud probes** | **Новый** | Внешние проверки доступности и латентности из целевых стран (Сингапур, Джакарта, Сан-Паулу, Москва). |

Интеграция всех перечисленных инструментов отражена на диаграмме [c2-eda-monitoring.puml](c2-eda-monitoring.puml) / [c2-eda-monitoring.png](c2-eda-monitoring.png).

---

## 4. Альтернативы

| Область | Альтернатива | Почему отклонили |
|---|---|---|
| **Брокер сообщений** | Оставить **RabbitMQ** | Не предназначен для 400k msg/s лога событий, нет нативного event replay (сообщение удаляется после ACK), сложнее гарантировать порядок при горизонтальном масштабировании консьюмеров. |
| **Брокер сообщений** | **Apache Pulsar** | Архитектурно мощный (разделение compute/storage через BookKeeper), но существенно сложнее в эксплуатации и меньше готовой экспертизы на рынке по сравнению с Kafka в KRaft-режиме. |
| **Stream Processing** | **Kafka Streams** | Только JVM (Java/Kotlin), а у нас Python/Go-сервисы; слабее для сложных многопотоковых окон, CEP и независимого масштабирования от API-подов. |
| **Saga** | **Чистая Choreography** | При 8+ состояниях, smart-wait и множественных отменах сложно отслеживать состояние поездки, дебажить зависшие процессы и безопасно менять порядок шагов. |
| **Saga** | **2PC / XA распределённые транзакции** | Блокировки между микросервисами, несовместимо с внешними PSP/картами, катастрофически бьёт по доступности и латентности. |
| **Логи** | **ELK (Elasticsearch + Logstash + Kibana)** | На объёмах 500k поездок (десятки ТБ логов/мес.) ELK в 3–5 раз дороже Loki+S3 по RAM и дискам; Loki уже есть в As-Is стеке. |
| **Трейсинг** | **Jaeger + Elasticsearch** | Выше стоимость хранения и сопровождения; Grafana Tempo использует объектное хранилище S3 и нативно интегрирован с существующей Grafana. |

---

## 5. Компромиссы и риски

| Компромисс / Риск | Последствие | Мера митигации |
|---|---|---|
| **`acks=1` для сырых GPS-координат** | При падении лидера партиции может пропасть 1–2 GPS-пакета водителя | Приемлемо: следующий пакет придёт через 4 с. Для всех бизнес- и платёжных топиков строго `acks=all` + `min.insync.replicas=2`. |
| **Eventual consistency между доменами** | Задержка обновления read-моделей и surge-цен (сотни мс – 10 с) | UX-индикация промежуточных состояний; фиксация цены через `quote_id` с TTL 3 мин, чтобы цена не «прыгала» в момент нажатия кнопки заказа. |
| **Высокая сложность эксплуатации Flink и Kafka** | Нужны компетенции по тюнингу JVM/RocksDB, rebalancing партиций, checkpointing | Managed Kafka (AWS MSK / Yandex Managed Kafka) где возможно; Flink Kubernetes Operator; выделенные SRE + runbooks; регулярные load-тесты. |
| **Взрыв кардинальности метрик в Prometheus** | Если добавить в label `booking_id`, `user_id` или `driver_id`, Prometheus упадёт по OOM | Строгие линтеры/правила: в labels метрик только низкокардинальные поля (`service`, `region`, `status_class`, `tenant_tier` — см. Task 5). ID сущностей — только в логах (Loki) и трейсах (Tempo). |
| **Рост стоимости трейсов при 400k msg/s** | 100% трассировка GPS-потока убьёт сеть и хранилище | GPS-телеметрия не трассируется по каждому пакету (только 0,01% или агрегированные метрики). Для бизнес-запросов — tail-based sampling в OTel Collector (100% ошибок и p99-хвостов, 5% успешных). |
| **Тяжёлый оркестратор в `Booking Service`** | Риск превратить Booking в «божественный» сервис | Оркестратор управляет **только** переходами состояний и командами; вся бизнес-логика расчёта цен, антифрода, списаний и подбора маршрутов строго остаётся в целевых сервисах. |
