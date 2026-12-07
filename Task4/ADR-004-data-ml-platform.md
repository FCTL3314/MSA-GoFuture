# ADR-004. Единая Data & ML платформа, интеграция с BI и обеспечение качества данных

### Автор
Никита Соловьёв

### Дата
07.12.2026

### Статус
Принято

---

## 1. Контекст

После декомпозиции монолита ([Task1](../Task1/ADR-001-domain-decomposition.md)) данные GoFuture распределены по 8 изолированным доменным БД и региональным кластерам Kafka ([Task2](../Task2/ADR-002-event-driven-architecture.md), [Task3](../Task3/ADR-003-multi-region-and-security.md)). В As-Is аналитика строилась на разрозненных ETL-процессах, Spark/Flink, ClickHouse и Yandex DataLens, без единого слоя сырых данных (Lakehouse), Feature Store, MLOps-контура и формального контроля качества данных.

Бизнесу требуется единая платформа данных, которая:
- собирает события и изменения из **всех микросервисов** без нагрузки на их OLTP-базы;
- питает **3 ключевые ML-модели** (динамическое ценообразование, прогнозирование спроса и «умное» перераспределение водителей, обнаружение мошенничества) как в **online** (real-time inference), так и в **offline** (обучение, бэктестинг);
- обеспечивает **оперативный и исторический BI** (DataLens + партнёрские отчёты);
- гарантирует **Data Quality** (чтобы «грязные» GPS-координаты, дубли событий или сломанная схема не обрушили surge-цены и не заблокировали честных водителей);
- соблюдает **Data Residency** (152-ФЗ, LGPD, PDP Law) — сырые ПДн обрабатываются внутри своего региона.

---

## 2. Требования

1. **Источники:** все 8 доменных микросервисов (`Booking`, `Driver`, `Geography`, `Pricing`, `Payments`, `Fraud`, `Notification`, `Analytics`) + внешние обогащающие источники (погода, праздники, городские события, пробки).
2. **Объём и скорость:**
   - Потоковый приём до **400 000 GPS msg/s** + **25 000 бизнес-событий/s** (~150 МБ/с сырого потока, ~10–13 ТБ/день сырой телеметрии до сжатия; с Parquet/Zstd и TTL 90 дн. — управляемый объём в S3).
   - **~43 млн поездок/день** (~65 ГБ/день, ~24 ТБ/год в OLTP/аналитике).
3. **Задержки (Freshness SLA):**
   - Online ML-фичи (surge, антифрод): **≤ 5–10 с**.
   - Real-time оперативные дашборды (ClickHouse + DataLens): **≤ 15–30 с**.
   - Аналитические витрины Gold / offline датасеты (Spark + dbt + Iceberg): **15–60 мин** (инкрементально) / **daily T+1** к 06:00 UTC для финансовых сверок.
4. **Одинаковость фич (No Training-Serving Skew):** одни и те же определения признаков используются при обучении и в online-инференсе.
5. **Воспроизводимость и аудит:** версионирование датасетов (time-travel), кода, гиперпараметров и моделей.
6. **Комплаенс:** изоляция PII в региональных Lakehouse-бакетах; в глобальный аналитический/ML-контур уходят только псевдонимизированные / агрегированные данные (без `phone`, `email`, `name`, `passport`, raw `PAN`).

---

## 3. Решение

### 3.1. Архитектурный паттерн: Kappa-First Lakehouse (Medallion Architecture)

Объединяем существующий стек GoFuture (**Kafka, Flink, Spark, ClickHouse, DataLens**) с открытым форматом таблиц **Apache Iceberg** поверх объектного хранилища **S3 / Yandex Object Storage**.

Организуем данные по **Medallion-архитектуре** (в каждом регионе — свой локальный слой с PII; обезличенные Gold-витрины и агрегаты могут федеративно читаться глобально):

| Слой | Хранилище / Формат | Что внутри | Обработка | Retention |
|---|---|---|---|---|
| **Bronze (Raw)** | S3 + **Apache Iceberg** (Parquet + Zstd) | Неизменяемая (append-only) сырая копия всех Kafka-событий (`*.events`, `*.telemetry`) и Debezium CDC WAL-снимков с тех. метаданными (`_ingested_at`, `_offset`, `_region`, `_schema_id`). | Kafka Connect Iceberg Sink / Apache Flink (zero-transform) | Бизнес-события: 2 года; сырой GPS: **90 дней** |
| **Silver (Cleaned & Conformed)** | S3 + **Apache Iceberg** (ACID upsert/merge, time-travel) | Дедуплицированные (по `event_id`), валидированные по схемам и DQ-правилам сущности; **PII маскирован / вынесен в защищённую таблицу с KMS BYOK**; нормализованные типы, валюты (в minor units + FX-курс), UTC-время, привязка к H3. | **Apache Flink** (near-real-time) + **Apache Spark** (batch merge/compaction) | Бизнес: 5 лет; GPS-треки: 90 дней (далее агрегация) |
| **Gold (Curated Marts & Features)** | **Apache Iceberg** (offline ML / heavy BI) + **ClickHouse** (sub-second serving BI) | Бизнес-витрины (`fact_trips`, `fact_payments`, `dim_drivers_anon`, `mart_h3_demand_supply`, `mart_unit_economics`, `mart_tenant_kpi`), витрины признаков для ML. | **dbt Core** (SQL-трансформации поверх Spark/ClickHouse) + **Apache Flink** (real-time витрины в ClickHouse) | ClickHouse hot: 12 мес.; Iceberg Gold: 5–7 лет |
| **Quarantine (Invalid Data)** | Kafka `*.dq-quarantine.v1` + S3 Iceberg `quarantine.*` | Записи, не прошедшие Data Quality проверки (битые координаты `lat=999`, отрицательная цена, null `booking_id`, нарушение бизнес-инвариантов) — **не блокируют пайплайн и не отравляют ML!** | Inline Flink DQ + Soda/Great Expectations | 30 дней + алерт владельцу домена |

---

### 3.2. Сбор данных из всех 8 микросервисов (Ingestion Layer)

Два взаимодополняющих канала, оба **не создают нагрузочных `SELECT`-запросов** на боевые OLTP-базы:

1. **Поток доменных событий и телеметрии (Primary — Kafka):**
   - `Booking`, `Driver`, `Pricing`, `Payments`, `Fraud`, `Notification` публикуют Avro-события через Transactional Outbox ([Task2](../Task2/ADR-002-event-driven-architecture.md)).
   - `Geography` публикует высокочастотный поток `DriverLocationUpdated` (~400k msg/s).
2. **Change Data Capture (CDC — Debezium):**
   - Захват изменений справочных и состоянийных таблиц из PostgreSQL WAL (тарифные сетки, промокоды, профили авто, геозоны PostGIS, реестр тенантов, fraud case resolutions — ground truth labels для обучения ML-антифрода!).
3. **Внешние источники (Connectors / Airflow / Kafka Connect):**
   - Погодные API (дождь резко поднимает спрос и снижает скорость), календари локальных праздников (ЮВА/LATAM/РФ), крупные городские события (концерты, матчи), курсы валют (для единого GMV в USD).

---

### 3.3. Feature Store и ML-платформа (MLOps)

#### Единый Feature Store — **Feast** (Offline: Iceberg + Online: Redis Cluster)
- Исключает **training-serving skew**: Data Scientist описывает фичу один раз в Git-репозитории (декларативный Python/YAML).
- **Online Store (Redis Cluster):** чтение за **p99 < 5–10 мс** при инференсе (пополняется из Flink в реальном времени и батч-материализацией из Spark).
- **Offline Store (Apache Iceberg):** point-in-time join (`ASOF JOIN`) без **data leakage** (утечки будущего!) при сборке обучающих выборок.

#### Стек MLOps
- **Оркестрация пайплайнов:** **Apache Airflow** (batch ETL, dbt, DQ-проверки, scheduled retraining) + **Kubeflow Pipelines** (ML training DAGs на GPU/CPU spot-нодах).
- **Трекинг экспериментов и реестр моделей:** **MLflow** (версии моделей, метрики, артефакты, стадии `Staging → Shadow → Canary → Production`).
- **Model Serving:** **KServe / NVIDIA Triton** (gRPC/HTTP, ONNX Runtime для низкой задержки < 15–30 мс, autoscaling по RPS, поддержка A/B-тестов и shadow mode).
- **Мониторинг ML-моделей (Drift):** **Evidently AI** → Prometheus/Grafana (data drift PSI/KS-test, concept drift, падение precision/recall/MAPE, bias по регионам).

#### Интеграция 3 целевых ML-моделей (Feedback Loop)

| ML-модель | Ключевые фичи | Частота переобучения | Способ инференса (Serving) | Куда идёт результат (Consumer) | Бизнес-метрика успеха |
|---|---|---|---|---|---|
| **1. Dynamic Surge Pricing** | `demand_supply_ratio` по H3 (1м/5м/15м), `quote_to_book_conv`, ETA, погода, историческая эластичность спроса по времени суток | Еженедельно + авто-триггер по drift | Batch/streaming (Flink + KServe каждые 10–30 с) + online lookup | `Pricing Service` (Redis surge-кэш + cap/guardrails правил) | Fill rate, GMV, конверсия quote→booking, отсутствие «шоковых» цен |
| **2. Demand & Smart Rebalancing Forecasting** | Исторические поездки по H3 (`r7`/`r8`), тренд последних 30 мин, события в городе, погода, завершающиеся поездки | Ежедневно (прогноз на горизонт 15м / 30м / 2ч) | Периодический scoring (каждые 5 мин) в Redis + Kafka | `Booking Service` (оптимальное окно `smart_wait` 5–15 с) + `Notification` (подсказки/стимулы водителям покинуть «горячую зону») | Driver utilization, снижение idle time и времени подачи (pickup ETA) |
| **3. Real-Time Fraud Detection** | Velocity-счётчики (поездки/отмены/карты за 15м/1ч/24ч), граф связей device/IP/card_token, скорость GPS-скачков, share совпадения треков | Еженедельно (+ онлайн-обновление rule engine мгновенно) | **Online sync** (gRPC KServe/ONNX, **p99 ≤ 25 мс**) + async deep scoring | `Fraud Service` (`ALLOW` / `STEP_UP 3DS` / `BLOCK`) | Precision/Recall, chargeback rate < 0,1%, false-positive rate < 0,3% |

---

### 3.4. Интеграция с BI-инструментами

- **ClickHouse (Distributed Cluster, per-region + федеративный глобальный слой):**
  - Оперативные real-time таблицы (`MergeTree` / `AggregatingMergeTree` / `ReplacingMergeTree`) наполняются напрямую из **Flink** (задержка 15–30 с) и **dbt/Spark** (Gold-витрины).
  - Партиционирование по `(toYYYYMM(event_date), region_id)`, сортировка с `tenant_id` в префиксе `ORDER BY` для мгновенных запросов по партнёрам (Task 5).
- **Yandex DataLens** *(переиспользуем из As-Is)* — основной BI-инструмент для продуктовых команд, операций, руководства и Data-аналитиков (дашборды GMV, fill rate, тепловые карты H3, воронка отмен, юнит-экономика, FinOps).
- **Trino (опционально для ad-hoc):** федеративные SQL-запросы Data-инженеров по холодным таблицам **Apache Iceberg** в S3 без перегрузки ClickHouse.
- **Embedded Partner Analytics (Task 5):** корпоративные клиенты и партнёры-тенанты видят **только свои** данные через `Analytics Service` / row-level security в ClickHouse (`tenant_id` из JWT).

---

### 3.5. Механизмы обеспечения качества данных (Data Quality — DQ)

«Мусор на входе — мусор в ценообразовании и антифроде». Применяем **эшелонированный контроль Data Quality** на всех этапах жизненного цикла данных (**Shift-Left DQ** — ловим ошибки как можно ближе к продюсеру!).

#### 6 измерений качества данных и конкретные проверки GoFuture

| Измерение DQ | Что проверяем | Конкретный пример правила для GoFuture | Порог / SLA |
|---|---|---|---|
| **1. Validity (Валидность)** | Соответствие схеме, типам, форматам, допустимым диапазонам | `lat ∈ [-90, 90]`, `lon ∈ [-180, 180]`, `currency ∈ ISO-4217`, `amount_minor >= 0`, `surge ∈ [0.8, 5.0]`, валидный `h3_index` | 99,99% (бизнес), 99,5% (GPS) |
| **2. Completeness (Полнота)** | Отсутствие неожиданных `NULL` и потерянных записей/партиций | `booking_id`, `tenant_id`, `region_id`, `created_at` — `NOT NULL`; сверка числа строк `Booking DB` vs `Silver.bookings` | ≥ 99,99% (100% для `Payments`) |
| **3. Uniqueness (Уникальность)** | Отсутствие дублей после `at-least-once` доставки и replay | Уникальность `event_id` в Silver; уникальность `(payment_id, ledger_entry_type)` в Gold | 100% в Silver/Gold |
| **4. Consistency (Согласованность)** | Кросс-доменные и временные инварианты | `completed_at >= started_at >= created_at`; сумма `fact_payments.captured` == сумме `fact_trips.paid_final` по региону за день; баланс double-entry ledger = 0 | Расхождение **0%** по финансам |
| **5. Timeliness / Freshness (Свежесть)** | Соответствие SLA задержки доставки | `driver-location` watermark lag ≤ 10 с; `ClickHouse.fact_trips` lag ≤ 60 с; `Gold daily` готов до 06:00 UTC | ≥ 99,9% соблюдения SLA |
| **6. Accuracy (Точность / Аномалии)** | Соответствие реальности, отсутствие статистических выбросов | Резкое падение объёма событий > 40% vs та же минута прошлой недели; медианная цена поездки отклонилась > 3σ; доля `distance_m = 0` среди завершённых поездок < 0,5% | Алерт при выходе за 3σ |

#### Выбранные инструменты и точки контроля (DQ Gates)

| Этап пайплайна | Инструмент / Механизм | Как работает | Действие при нарушении |
|---|---|---|---|
| **Gate 1: CI/CD + Продюсер (Shift-Left)** | **Data Contracts (YAML) + Schema Registry (Avro)** | Каждый доменный сервис заключает **Data Contract** (схема, семантика, владелец, PII-теги, SLA свежести, SLO качества). Schema Registry в режиме `BACKWARD_TRANSITIVE` **блокирует** несовместимые PR ещё в CI. | Fail сборки CI / отказ публикации продюсера. |
| **Gate 2: Streaming (Inline)** | **Apache Flink Side-Output DQ + Quarantine Topic** | Легковесные проверки валидности (диапазон координат, null ключи, schema version) прямо в потоке **без остановки job**. | Невалидная запись уходит в `<reg>.*.dq-quarantine.v1` + инкремент `dq_invalid_records_total`; валидные идут дальше. |
| **Gate 3: Bronze → Silver (Batch/Micro-batch)** | **Soda Core** *(или Great Expectations)* в Airflow/Spark | Декларативные YAML-проверки (`SodaCL`): completeness, uniqueness, freshness, volume anomalies, regex, cross-table checks. | **Circuit Breaker (Write-Audit-Publish паттерн в Iceberg!):** пишем в branch/snapshot Iceberg → прогоняем DQ → если критичный тест упал, **НЕ публикуем** snapshot в prod-таблицу! |
| **Gate 4: Silver → Gold (BI & Marts)** | **dbt tests + Elementary** | Встроенные тесты `not_null`, `unique`, `accepted_values`, `relationships`, unit-тесты SQL-логики и custom финансовые reconciliation-тесты (сверка с `Payments`). | Блокировка обновления Gold-витрины, сохранение предыдущей консистентной версии (rollback по Iceberg snapshot ID за секунду), алерт в Slack/PagerDuty. |
| **Gate 5: ML Features & Models** | **Evidently AI + Feast validation** | Мониторинг распределения фич (PSI, null-rate spike, min/max drift) перед обучением и в online-serving. | Блокировка авто-выкатки новой ML-модели в `Production`; при severe drift в prod — fallback на стабильную предыдущую версию или rule-based тариф. |
| **Gate 6: Каталог, Lineage и Ownership** | **DataHub + OpenLineage (Marquez)** | Автоматический сбор **column-level lineage** (из Kafka, Flink, Spark, dbt, Airflow, ClickHouse, MLflow, DataLens), реестр PII-тегов, карточка владельца (Data Owner + Data Steward) и отображение статуса DQ-тестов прямо в каталоге. | Быстрый root-cause анализ (за 2 минуты видно, какой сервис сломал дашборд CFO или модель surge). |

#### Паттерн **Write-Audit-Publish (WAP)** в Apache Iceberg
Выбираем именно Iceberg, в том числе ради встроенного branching/snapshotting:
1. **Write:** Spark/dbt записывает новый батч в изолированную ветку `audit_branch` (пользователи BI и ML её не видят).
2. **Audit:** Soda Core / dbt tests проверяют полноту, уникальность и финансовый баланс.
3. **Publish:** при 100% прохождении критичных проверок выполняется атомарный `fast-forward` в `main`. При ошибке — данные остаются в `audit_branch` для расследования, а дашборды и ML не портятся.

#### Обоснование выбора **Soda Core + dbt tests** вместо одного Great Expectations
- **dbt tests** естественны для аналитиков (SQL/YAML рядом с трансформациями Gold).
- **Soda Core (SodaCL)** компактнее и легче в поддержке для инженеров (чистый читаемый YAML, нативные проверки freshness/volume anomalies, интеграция со Spark, ClickHouse, Airflow и DataHub), тогда как Great Expectations часто разрастается в тяжёлый шаблонный JSON/Python-код. *(При желании команды Great Expectations является валидной drop-in заменой на Gate 3.)*

---

## 4. Альтернативы

| Область | Альтернатива | Почему отклонили |
|---|---|---|
| **Хранилище Lakehouse** | Только **ClickHouse** без S3 Lakehouse (Iceberg) | Хранить сырые JSON/Avro-события и 10+ ТБ/день GPS-треков на SSD ClickHouse дорого; нет нативного WAP branching и удобного point-in-time чтения для Spark/ML training. Связка **Iceberg (дёшево + ACID + ML) + ClickHouse (молниеносный BI)** оптимальна. |
| **Хранилище Lakehouse** | Классический **Greenplum / Vertica / Snowflake** | Snowflake не подходит для 152-ФЗ (нет в РФ) и дорог на потоке 400k msg/s; Greenplum тяжелее в обслуживании и хуже работает с объектным хранилищем и ML-нагрузками. |
| **Формат таблиц** | **Delta Lake / Apache Hudi** | Delta Lake исторически теснее связан с экосистемой Databricks; **Apache Iceberg** стал открытым индустриальным стандартом с лучшей поддержкой Flink, Spark, Trino, ClickHouse и нативным branching (WAP). |
| **Архитектура** | Классическая **Lambda** (два разных кода для batch и stream) | Двойная поддержка бизнес-логики и вечные расхождения между real-time и дневными отчётами. В **Kappa-first** единый источник правды — Kafka/Iceberg, а Spark используется для compaction, backfill и тяжёлых ML-выборок. |
| **Feature Store** | Считать фичи прямо в коде микросервисов и в Jupyter-ноутбуках раздельно | Гарантированный **training-serving skew**, утечки данных из будущего и дублирование усилий между 3 ML-командами. |
| **BI** | Полная миграция на Tableau / Power BI | Лицензионные затраты и ограничения в РФ; **Yandex DataLens** уже используется в GoFuture (плюс для зарубежных партнёров можно легко подключить Apache Superset к тому же ClickHouse). |

---

## 5. Компромиссы и риски

| Компромисс / Риск | Последствие | Мера митигации |
|---|---|---|
| **Стоимость хранения сырых GPS-треков** | 400k msg/s ≈ 10+ ТБ/день в сыром виде (до сжатия) | Бинарный Avro в Kafka (retention 24 ч), Parquet + Zstd в Iceberg (сжатие ×5–8 → ~1,5 ТБ/день), downsampling (прореживание до 1 точки / 10–15 с для стоящих авто), жёсткий TTL **90 дней** с агрегацией до H3. |
| **Сложность Data-стека (Kafka + Flink + Spark + Iceberg + dbt + ClickHouse + Feast)** | Высокая нагрузка на команду Data Engineers | Поэтапное внедрение: в Волна 1 (2 мес.) — только `Debezium → Kafka → ClickHouse → DataLens`; Iceberg, Feast и полный MLOps добавляются параллельно в мес. 3–9. Максимальное использование managed-сервисов. |
| **Обучение глобальных ML-моделей при строгой Data Residency** | Нельзя слить сырые ПДн из РФ, Индонезии и Бразилии в один бакет | 1) В ML-моделях ценообразования и спроса **вообще нет PII** (только H3-ячейки, время, погода, агрегаты). 2) Для антифрода — обучение региональных моделей локально внутри региона (или **псевдонимизированные признаки + federated/transfer learning**). |
| **Small Files Problem в S3 / Iceberg при потоковой записи** | Деградация скорости чтения Spark/Trino и рост числа S3 API-запросов | Регулярные maintenance-джобы Iceberg (`rewrite_data_files` compaction до 256–512 МБ, `expire_snapshots`, `remove_orphan_files`) в Airflow. |
| **Ложные срабатывания DQ Circuit Breaker** | Из-за некритичного правила задержится обновление BI-дашборда | Разделение проверок на **Blocking (Severity P0/P1)** — останавливают публикацию (`null booking_id`, финансовый дисбаланс) и **Advisory (Warn)** — публикуют данные, но шлют предупреждение владельцу. |
