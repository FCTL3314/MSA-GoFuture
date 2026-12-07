# MSA-GoFuture — целевая микросервисная архитектура платформы такси «GoFuture»

Итоговый проектный кейс по курсу «Микросервисная архитектура».  
**Автор:** Никита Соловьёв · **Дата:** 07.12.2026

## О проекте

Платформа агрегации такси **GoFuture** переходит от монолита на Django с общей PostgreSQL к распределённой, событийной, мультирегиональной и мультитенантной микросервисной архитектуре для экспансии на рынки **Юго-Восточной Азии** и **Южной Америки**.

### Целевые показатели (As-Is → 2 месяца → 1 год)

| Метрика | As-Is (монолит) | Через 2 месяца (веха) | Через 1 год (цель) |
|---|---|---|---|
| Конкурентные активные поездки | > 100 000 (каскадные отказы) | > 200 000 (стабильно) | **≥ 500 000** |
| Доступность критических сервисов | Инциденты | −70% инцидентов | **99,99%** (Tier-0) / **99,95%** (Tier-1/2)\* |
| MTTR (время восстановления) | > 4 часов | ≤ 1 часа | **≤ 15 минут** |
| Time-to-market новых функций | ≥ 6 месяцев | ≤ 3 месяцев | **≤ 2 недель** |
| Время CI-сборки | > 30 минут | ≤ 15 минут | **≤ 5–8 минут** (per service) |
| География развёртывания | 1 регион | 1 регион (Multi-AZ) | **4 активных региона + DR** |
| Запуск новой страны / партнёра | ≥ 6 месяцев | Адаптеры в работе | **2–4 недели** (авто-провижининг 15–45 мин) |
| Оптимизация затрат | Ручной vertical scale | Базовый автоскейлинг | **−40% unit-cost** (HPA/KEDA + FinOps) |

*\*В общем описании кейса указано 99,95%, в Task 3 — 99,99%. В решении SLA разведён по тирам: критичный hot-path поездки в multi-region — 99,99% (≤ 52,6 мин/год), вспомогательные/платформенные сервисы — 99,95% (≤ 4,38 ч/год).*

---

## Навигация по заданиям и артефактам

Все архитектурные решения оформлены в формате **ADR** (`Контекст → Требования → Решение → Альтернативы → Компромиссы`), диаграммы — в **PlantUML (C4)** с отрендеренными PNG.

> *Примечание по опечаткам в условии:* в шапке упомянуты `Task1`–`Task4`, но по тексту и чек-листу сдаются **5 директорий** (`Task1`–`Task5`). В `Task4` и `Task5` в условии продублирован заголовок, ниже указано фактическое содержание.

| Директория | Тема | Ключевые решения | Артефакты |
|---|---|---|---|
| [**Task1**](Task1/README.md) | Проектирование доменов и декомпозиция | 8 доменов (`Booking`, `Driver`, `Geography`, `Pricing`, `Payments`, `Fraud`, `Notification`, `Analytics`) с Database-per-Service, 19 НФТ + capacity planning, 4 волны миграции на 12 мес. (Strangler Fig + ACL + dual-mode auth + CDC backfill без простоя) | [ADR-001](Task1/ADR-001-domain-decomposition.md) · [C2 To-Be](Task1/c2-to-be.png) ([.puml](Task1/c2-to-be.puml)) · [Roadmap](Task1/migration-roadmap.png) ([.puml](Task1/migration-roadmap.puml)) |
| [**Task2**](Task2/README.md) | Event-Driven архитектура и мониторинг | CloudEvents 1.0 + Avro + Schema Registry (`BACKWARD_TRANSITIVE`), региональные топики Kafka (до 400k GPS msg/s), Apache Flink (surge pricing по H3, smart rebalancing, GPS fraud CEP), **Orchestration Saga** в `Booking Service`, Outbox/Debezium + Inbox + Retry/DLQ, мониторинг (OTel, Prometheus/Thanos, Loki, Tempo, Grafana, Alertmanager, Burrow) | [ADR-002](Task2/ADR-002-event-driven-architecture.md) · [C2 EDA & Monitoring](Task2/c2-eda-monitoring.png) ([.puml](Task2/c2-eda-monitoring.puml)) · [Booking Saga](Task2/saga-booking-flow.png) ([.puml](Task2/saga-booking-flow.puml)) |
| [**Task3**](Task3/README.md) | Высокая нагрузка, Multi-Region, Failover и безопасность | **4 активных региона + DR** (`ap-southeast-1` Сингапур, `ap-southeast-3` Джакарта, `sa-east-1` Сан-Паулу + GCP local DR, `ru-central1` Москва + РФ DR, `us-east-1` LATAM North/Control Plane), cell-архитектура, трёхуровневая геомаршрутизация, 14 сценариев отказа (RTO ≤ 5 мин), Defense-in-Depth (**все изменения безопасности на C2 выделены красным**), комплаенс (LGPD, PDPA, PDP Law, 152-ФЗ, PCI DSS v4.0) | [ADR-003](Task3/ADR-003-multi-region-and-security.md) · [C2 Security (red)](Task3/c2-security-changes.png) ([.puml](Task3/c2-security-changes.puml)) · [Replication](Task3/replication-scheme.png) ([.puml](Task3/replication-scheme.puml)) · [GeoRouting](Task3/georouting-scheme.png) ([.puml](Task3/georouting-scheme.puml)) · [Failover C4](Task3/c4-failover.png) ([.puml](Task3/c4-failover.puml)) |
| [**Task4**](Task4/README.md) | Data & ML платформа, BI и Data Quality | Kappa-first Lakehouse (S3 + **Apache Iceberg**, Medallion Bronze/Silver/Gold) + ClickHouse + Yandex DataLens, Feast Feature Store (Redis + Iceberg), MLOps (Kubeflow, MLflow, Airflow, KServe/Triton) для 3 моделей (Dynamic Pricing, Demand Forecasting, Fraud Detection), **6 DQ Gates** (Data Contracts, Flink Quarantine, Soda Core + dbt WAP, Evidently AI, DataHub/OpenLineage) | [ADR-004](Task4/ADR-004-data-ml-platform.md) · [C4 Data & ML Pipeline](Task4/c4-data-ml-pipeline.png) ([.puml](Task4/c4-data-ml-pipeline.puml)) |
| [**Task5**](Task5/README.md) | Мультитенантность, IAM, онбординг и мониторинг | Гибридная изоляция данных (**Pool** RLS / **Bridge** separate schema / **Silo** dedicated DB+ns+BYOK), IAM на **Keycloak** (Organizations + Enterprise Realms, SAML 2.0/OIDC SSO, SCIM, MFA) + **OPA**, автоматический onboarding через **Temporal Saga + Terraform/ArgoCD** с auto-rollback и тестом изоляции, multi-tenant мониторинг (Loki `X-Scope-OrgID`, ClickHouse metering без взрыва кардинальности, FinOps), **таблица из 14 ролей RBAC/ABAC** | [ADR-005](Task5/ADR-005-multitenancy-and-iam.md) · [C2 Multitenancy & IAM](Task5/c2-multitenancy-iam.png) ([.puml](Task5/c2-multitenancy-iam.puml)) · [Onboarding Flow](Task5/onboarding-flow.png) ([.puml](Task5/onboarding-flow.puml)) |

---

## Сквозной технологический стек (To-Be)

- **Сервисы:** Python (FastAPI) для доменной логики + Go для latency-sensitive потоков (`Geography`, `Pricing` hot-path, `WebSocket Gateway`).
- **Интеграция и стриминг:** Kong/Envoy API Gateway, gRPC / REST, Apache Kafka (KRaft), Avro + Schema Registry, Debezium CDC (Transactional Outbox), Apache Flink.
- **Хранилища:** PostgreSQL 16 (+ PostGIS, RLS, Patroni/Aurora), Redis Cluster, Elasticsearch, ClickHouse, S3 + Apache Iceberg.
- **ML & BI:** Feast, Apache Spark, dbt Core, Apache Airflow, Kubeflow, MLflow, KServe/Triton, Yandex DataLens, Trino, Soda Core, Evidently AI, DataHub.
- **Безопасность и IAM:** Cloudflare/Shield DDoS & WAF, Cilium eBPF / Istio mTLS, Keycloak, OPA, HashiCorp Vault + Cloud KMS (BYOK), Falco + Wazuh SIEM.
- **Инфраструктура и Observability:** Managed Kubernetes (AWS EKS + Yandex MK8s), Terraform, Helm, ArgoCD, Temporal, OpenTelemetry, Prometheus + Thanos, Grafana, Loki, Tempo, Alertmanager, Sentry.

## Пересборка диаграмм (без локальных зависимостей, через Docker)

```bash
docker run --rm -v "$PWD:/work" -w /work \
  -e PLANTUML_LIMIT_SIZE=16384 \
  plantuml/plantuml:latest -tpng -charset UTF-8 \
  Task1/*.puml Task2/*.puml Task3/*.puml Task4/*.puml Task5/*.puml
```
