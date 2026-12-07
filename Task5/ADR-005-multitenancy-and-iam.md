# ADR-005. Мультитенантная платформа, IAM (RBAC/SSO), автоматизированный онбординг и мониторинг

### Автор
Никита Соловьёв

### Дата
07.12.2026

### Статус
Принято

---

## 1. Контекст

Финальная бизнес-цель «GoFuture» — трансформироваться из монолитного агрегатора в **мультитенантную экосистему**, где внешние партнёры в новых странах и регионах (локальные таксопарки, банки, супераппы, e-commerce и корпоративные клиенты) могут быстро запускать собственные сервисы поверх платформы с:
- гарантированной изоляцией данных и отсутствием утечек между партнёрами (`cross-tenant isolation`);
- кастомизацией тарифов, брендинга, фич, локальных PSP и карт без форков кодовой базы;
- корпоративным SSO, гибким ролевым доступом и self-service API для разработчиков партнёра;
- запуском новых рынков/партнёров за **2–4 недели** (а технический провижининг тенанта — за **минуты/часы**) вместо ≥ 6 месяцев.

Решение строится поверх 8 доменных микросервисов ([Task1](../Task1/ADR-001-domain-decomposition.md)), событийной платформы Kafka/Flink ([Task2](../Task2/ADR-002-event-driven-architecture.md)), multi-region cell-архитектуры с Zero Trust ([Task3](../Task3/ADR-003-multi-region-and-security.md)) и Data/ML платформы ([Task4](../Task4/ADR-004-data-ml-platform.md)).

---

## 2. Требования

1. **Изоляция данных:** нулевой риск чтения/записи данных чужого тенанта (defense-in-depth — не полагаться только на `WHERE tenant_id = ?` в коде!).
2. **Гибкость по размеру и регуляторике партнёра:** от малых таксопарков и B2B-клиентов (сотни–тысячи) до крупных банков/супераппов с жёсткими требованиями выделенной БД и собственных ключей шифрования (**BYOK**).
3. **Защита от «шумного соседа» (Noisy Neighbor):** всплеск трафика или промо-акция одного партнёра не должна деградировать SLA остальных.
4. **IAM и SSO:** централизованная аутентификация (OIDC/OAuth 2.0), федерация с корпоративными IdP партнёров (SAML 2.0 / OIDC), MFA, RBAC + ABAC, M2M-токены для партнёрских API, неизменяемый аудит.
5. **Автоматизированный onboarding:** self-service портал, минимум ручных шагов (только KYB/комплаенс-проверка), воспроизводимый GitOps-провижининг, автоматический откат при сбое.
6. **Наблюдаемость и FinOps:** изолированный доступ партнёров к их метрикам/логам/SLA, учёт потребления ресурсов (chargeback/showback), отсутствие взрыва кардинальности в Prometheus.

---

## 3. Решение

### 3.1. Тиры партнёров и гибридная модель изоляции данных

Чистый *Silo* (отдельный кластер и БД каждому мелкому партнёру) разорит по затратам и убьёт цель `−40% TCO`, а чистый *Pool* (все в одной таблице) не пройдёт аудит крупных банков и регуляторов в ЮВА/LATAM. Поэтому выбираем **гибридную модель (Pool / Bridge / Silo)** в зависимости от тира тенанта:

| Тир партнёра | Типичный клиент | Модель БД (PostgreSQL) | Compute (Kubernetes) | Шифрование (KMS) | Время авто-онбординга |
|---|---|---|---|---|---|
| **Standard (Pool)** | Малые таксопарки, SMB-корпоративные клиенты, e-commerce стартапы | Общая БД и схема + колонка `tenant_id` + **PostgreSQL Row-Level Security (RLS)** | Общий пул подов (shared namespace) + квоты/rate limit | Общий региональный KMS-ключ + envelope enc. PII | **≤ 15 минут** (полностью авто) |
| **Business (Bridge)** | Средние региональные операторы такси, крупные корп. клиенты | Общая БД, **отдельная схема (`schema_tnt_xxx`)** + выделенная DB-роль с `search_path` + RLS | Общий пул с выделенными HPA-квотами / bulkhead-очередями | Отдельный KMS data key на тенанта | **≤ 45 минут** (полностью авто) |
| **Enterprise / Regulated (Silo)** | Крупные банки, супераппы, гос-/строго регулируемые партнёры (Индонезия/Бразилия/РФ) | **Выделенный инстанс PostgreSQL** (физ. изоляция, свой backup schedule) | **Выделенный K8s namespace** (при необходимости — dedicated node group + NetworkPolicy) | **BYOK / HYOK** (собственный ключ KMS партнёра) | **1–3 дня** (авто-IaC + KYB/security sign-off) |

#### Как защищена PostgreSQL RLS (для Pool-тира)
На каждом входящем запросе middleware микросервиса (внутри транзакции `SET LOCAL`) устанавливает контекст сессии **исключительно из криптографически проверенного JWT** (а не из тела запроса!):
```sql
-- В начале каждой транзакции:
SET LOCAL app.current_tenant_id = 'tnt_partner_sg_042';

-- Политика на уровне PostgreSQL (работает даже если разработчик забыл WHERE!):
ALTER TABLE bookings ENABLE ROW LEVEL SECURITY;
ALTER TABLE bookings FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON bookings
    USING (tenant_id = current_setting('app.current_tenant_id', true)::text)
    WITH CHECK (tenant_id = current_setting('app.current_tenant_id', true)::text);
```
Приложение подключается под **не-superuser** ролью без `BYPASSRLS`. Если `app.current_tenant_id` не задан — запрос возвращает 0 строк / ошибку (fail-closed!).

#### Изоляция в остальных хранилищах и инфраструктуре

| Компонент | Standard (Pool) / Business (Bridge) | Enterprise (Silo) |
|---|---|---|
| **Apache Kafka** | Общие региональные топики + обязательный заголовок/поле `gofuturetenantid` в CloudEvents; валидация в консьюмере | **Выделенные топики** `<reg>.<tenant>.<domain>.events.v1` + Kafka ACL (`Principal: User:tnt_xxx`) + клиентские квоты `producer_byte_rate` |
| **Redis Cluster** | Строгий префикс ключей `tnt:{tenant_id}:<key>` (Redis ACL `~tnt:xxx:*`) | Выделенный Redis-инстанс / кластер |
| **Elasticsearch** | Общий индекс с `filter: {term: {tenant_id}}` + Document-Level Security (DLS) | Отдельный индекс `geo-addresses-<tenant_id>` |
| **S3 / Lakehouse (Iceberg)** | Партиционирование/префикс `s3://gf-<reg>/tenants/<tenant_id>/...` + IAM policy condition | Отдельный S3-бакет + свой KMS BYOK ключ |
| **ClickHouse (BI)** | `tenant_id` в префиксе `ORDER BY` + **ClickHouse Row Policy** (`CREATE ROW POLICY ... USING tenant_id = ...`) | Отдельная база / квотированный кластер |
| **Noisy Neighbor защита** | Per-tenant rate limiting (Kong/Envoy token bucket), priority queues, max concurrent requests, circuit breaker per tenant | Физическая изоляция compute/DB + гарантированный capacity |

#### Кастомизация функциональности без форков кода
- **Tenant Config Service:** единый кэшируемый конфиг (валюта, язык/i18n, тарифная сетка, брендинг white-label — лого, цвета, домен `taxi.partner.com`, комиссия, правила отмены).
- **Feature Flags (Unleash / OpenFeature):** выборочное включение модулей (`smart_wait`, `surge_ml`, `cash_payments`, `corporate_invoicing`) по `tenant_id`.
- **Plugin Adapters (SPI):** декларативная привязка локального PSP (свои креды партнёра в HashiCorp Vault) и картографического провайдера.
- **Self-Service Developer Portal & Webhooks:** партнёр регистрирует OAuth2 M2M-приложения, управляет API-ключами, настраивает подписанные webhooks (`HMAC-SHA256`) для интеграции со своим супераппом/банком и тестирует в **Sandbox-окружении** (`sandbox.api.gofuture.com`).

---

### 3.2. IAM-система с ролевым доступом (RBAC/ABAC) и SSO

Центральный компонент — **Keycloak** (HA multi-AZ кластер в каждом регионе с репликацией конфига тенантов из Control Plane) + **OPA (Open Policy Agent)** для тонких ABAC-политик.

#### Топология в Keycloak
- **Standard / Business тенанты:** единый региональный Realm (`gofuture-partners`) с механизмом **Keycloak Organizations** (избегаем деградации памяти и стартапа при > 1 000 реалмов!).
- **Enterprise тенанты:** при регуляторном требовании — **выделенный Realm** (`tnt-<enterprise>`) со своей политикой паролей, TTL токенов, кастомной страницей логина и отдельным набором ключей подписи.
- **B2C (пассажиры и водители):** отдельный Realm (`gofuture-users`), чтобы массовые логины миллионов пользователей (телефон/OTP, Apple/Google Sign-In) не влияли на админку и SSO партнёров.

#### Поддержка SSO (Identity Federation)
- Партнёры и корпоративные клиенты подключают свой корпоративный IdP (**Microsoft Entra ID / Azure AD, Okta, Google Workspace, ADFS, Yandex Cloud Organization**) через **SAML 2.0** или **OpenID Connect (OIDC)** в self-service режиме (загрузка metadata XML/URL + доменная верификация DNS TXT).
- **JIT (Just-In-Time) Provisioning + SCIM 2.0:** при увольнении сотрудника в IdP партнёра доступ в GoFuture отзывается автоматически (SCIM deprovisioning + короткий access token TTL = **5–15 мин** + refresh token revocation).
- **MFA (TOTP / WebAuthn / FIDO2):** обязательна для всех привилегированных ролей (`Platform Super Admin`, `Platform Security/SRE`, `Tenant Admin`, `Finance Manager`).

#### Структура tenant-scoped JWT (пример claims)
```json
{
  "iss": "https://auth.sg.gofuture.com/realms/gofuture-partners",
  "sub": "usr_7f8a92c1",
  "aud": ["gofuture-api"],
  "exp": 1765097100,
  "tenant_id": "tnt_bank_asia_01",
  "tenant_tier": "enterprise",
  "home_region": "ap-southeast-1",
  "roles": ["tenant_finance_manager"],
  "scopes": ["payments:read", "payouts:approve", "reports:export"],
  "amr": ["pwd", "otp"],
  "isolation_mode": "silo"
}
```

#### Цепочка авторизации (RBAC + ABAC)
1. **API Gateway (Kong / Envoy):** проверяет подпись JWT по локальному **JWKS-кэшу** (TTL 1 ч → resilience при падении Keycloak!), проверяет `exp`, `aud`, соответствие `home_region` и host/route тенанта, проставляет доверенные внутренние заголовки `X-GF-Tenant-ID`, `X-GF-Roles`, `X-GF-Isolation`. (Любые аналогичные заголовки от внешнего клиента **принудительно затираются** на входе!)
2. **OPA (Open Policy Agent sidecar / library):** проверяет **RBAC + ABAC** (например: `role == tenant_ops_manager AND resource.tenant_id == jwt.tenant_id AND resource.city in user.allowed_cities AND pii_access_reason != null`).
3. **Database Layer (PostgreSQL RLS / ClickHouse Row Policy / Vault path):** последняя линия обороны — даже при баге в коде сервиса чужие строки недоступны.
4. **M2M (внешние API партнёров):** OAuth 2.0 `client_credentials` grant (или mTLS client certificates для банков/Enterprise) с узкими scopes и обязательной ротацией секретов.

---

### 3.3. Таблица ролей и уровней доступа к данным (RBAC/ABAC Matrix)

*Обозначения прав: `C` — Create, `R` — Read, `U` — Update, `D` — Delete / Soft-delete, `R (mask)` — чтение с маскированием ПДн (`+65 **** 1234`), `R (anon)` — только обезличенные агрегаты, `JIT` — временный доступ по тикету с одобрением (Break-Glass / Just-in-Time) и записью в WORM-аудит, `—` — нет доступа.*

| # | Роль | Контур / Уровень | Scope изоляции | Поездки (`Booking`) | Профили / PII (`User/Driver`) | Платежи и Ledger (`Payments`) | Тарифы и промо (`Pricing`) | Антифрод и блокировки (`Fraud`) | Аналитика и BI (`ClickHouse`) | Конфиги тенанта / IAM / API keys | Аудит-логи и мониторинг | SSO / MFA |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | **Platform Super Admin** | GoFuture (Global) | All tenants (metadata) | `JIT` (R) | **—** (`JIT` по инциденту) | **—** (только мета) | `R` (шаблоны) | `R` (глоб. правила) | `R (anon)` | `CRUD` (все тенанты, kill-switch) | `R` (все WORM-логи, без `D`!) | SSO + **WebAuthn MFA** |
| 2 | **Platform SRE / DevOps** | GoFuture (Ops) | Infra / All regions | **—** | **—** (нет доступа к PII!) | **—** | **—** | **—** | `R (anon)` (метрики) | `R/U` (квоты, Infra IaC) | `R` (Prometheus, Loki без PII, Tempo) | SSO + **MFA** |
| 3 | **Platform Security / DPO** | GoFuture (Sec) | Regional / Global | `JIT` (R) | `JIT` (DSAR/комплаенс) | `R (audit)` | **—** | `R/U` (политики) | `R (anon)` | `R` (IAM/KMS audit, блок ключей) | `R` (SIEM WORM, full access log) | SSO + **WebAuthn MFA** |
| 4 | **Platform Data / ML Eng** | GoFuture (Data) | Regional Lakehouse | `R (anon)` | **—** (PII замаскирован) | `R (anon)` | `R (anon)` | `R (anon)` | `CRUD` (витрины, ML) | **—** | `R` (DQ / ML drift / DataHub) | SSO + **MFA** |
| 5 | **Tenant Admin** *(Partner Owner)* | Партнёр (Tenant) | `tenant_id == own` | `R` | `R (mask)` / `U` (staff) | `R` | `CRUD` | `R/U` (локальные) | `R` (свой тенант) | `CRUD` (брендинг, SSO, роли, webhooks) | `R` (свои логи, SLO, audit) | **Partner SSO + MFA** |
| 6 | **Tenant Ops / Fleet Manager** | Партнёр (Tenant) | `tenant_id == own` (+ city ABAC) | `R/U` (назначение, отмена) | `R (mask)` (водители парка, смены) | `R` (без токенов карт) | `R/U` (в лимитах) | `R` (сигналы парка) | `R` (оперативные KPI) | `R` (конфиги автопарка) | `R` (операц. дашборды) | Partner SSO + MFA |
| 7 | **Tenant Finance Manager** | Партнёр (Tenant) | `tenant_id == own` | `R` (суммы, чеки) | `R (mask)` (реквизиты выплат) | `R/U` (payouts, refunds, invoices)\* | `R` (промо-бюджеты) | `R` (чарджбэки) | `R` (фин. витрины, экспорт) | `R/U` (PSP креды через Vault) | `R` (фин. аудит-лог) | Partner SSO + **MFA** |
| 8 | **Tenant Support Agent** | Партнёр (Tenant) | `tenant_id == own` (ticket scope) | `R/U` (компенсация, отмена) | `R (mask)` (unmask по тикету + лог!) | `R` (чеки; refund до лимита) | `R` (промо-выдача в лимите) | `R` (статус блока) | **—** | **—** | **—** (все действия логируются!) | Partner SSO + MFA |
| 9 | **Tenant Fraud Analyst** | Партнёр (Tenant) | `tenant_id == own` | `R` (треки 90d) | `R` (в рамках кейса + лог) | `R` (tx-метаданные) | `R` | `CRUD` (кейсы, блок-листы) | `R` (антифрод BI) | **—** | `R` (аудит решений) | Partner SSO + MFA |
| 10 | **Tenant Developer (API)** | Партнёр (Tech) | `tenant_id == own` (Sandbox/Prod) | `R` (только Sandbox; в Prod — по scope) | **—** | **—** | `R` (Sandbox) | **—** | **—** | `CRUD` (API keys, OAuth clients, webhooks) | `R` (API error logs, rate limits) | Partner SSO + MFA |
| 11 | **Corporate Client Admin** | B2B-клиент | `tenant_id` + `org_id == own` | `R` (поездки сотрудников) | `CRUD` (лимиты своих сотрудников) | `R` (счета, акты, экспорт) | `R` (корп. тариф) | **—** | `R` (отчёты расходов) | `U` (SSO/SCIM своей компании) | `R` (лог админов org) | Corp SSO + MFA |
| 12 | **External API Client (M2M)** | Суперапп / Банк | `tenant_id == own` (OAuth scopes) | `C/R/U` (созданные клиентом) | **—** (только `external_user_id`) | `C/R` (инициация/статус) | `R` (котировки) | **—** | `R` (webhook / API KPI) | **—** | **—** | OAuth2 `client_credentials` / mTLS |
| 13 | **Driver (Водитель)** | B2C / Парк | `driver_id == sub` (+ `tenant_id`) | `R/U` (только свои заказы) | `R/U` (свой профиль, доки) | `R` (свой баланс и выплаты) | `R` (surge-карта) | **—** | `R` (личная статистика) | **—** | **—** | OTP / Passkey |
| 14 | **Passenger (Пассажир)** | B2C / Corp | `passenger_id == sub` (+ `tenant_id`) | `C/R/U` (только свои поездки) | `R/U/D` (свой профиль, DSAR!) | `C/R` (свои токены карт и чеки) | `R` (свои котировки) | **—** | **—** | **—** | **—** | OTP / Apple / Google |

*\*Примечание (Segregation of Duties — SoD): никто, включая `Platform Super Admin` и `Tenant Finance Manager`, не имеет права `DELETE` / `UPDATE` на завершённые проводки `Payments` ledger (корректировки только через компенсирующую проводку `double-entry`) и на WORM аудит-логи в SIEM.*

---

### 3.4. Автоматизированный процесс подключения новых партнёров (Onboarding)

Детальные потоки данных и rollback — на диаграмме [onboarding-flow.puml](onboarding-flow.puml) / [onboarding-flow.png](onboarding-flow.png).

#### Этапы онбординга (сокращение с 6 мес. до 15–45 мин для Standard/Business и 1–3 дней для Enterprise)

1. **Заявка и Self-Service регистрация:** партнёр на **Partner Portal** указывает страну/регион, бизнес-модель (такси/банк/корп.), тир (`Standard`/`Business`/`Enterprise`), домен white-label, валюту, локальный PSP, загружает юр. документы.
2. **Мгновенный доступ в Sandbox:** параллельно с проверкой документов партнёр **сразу** получает ключи от песочницы (`sandbox.api.gofuture.com`) и OpenAPI/SDK, чтобы его разработчики начали интеграцию, не дожидаясь юристов.
3. **KYB / Compliance Gate:** автоматическая проверка юрлица/санкций + (для Enterprise/регулируемых) ручное одобрение Compliance/Legal. После одобрения `Tenant Management Service` генерирует событие `TenantApproved` (`tenant_id`, `tier`, `target_region`).
4. **Оркестрация провижининга (Temporal Workflow — идемпотентная Saga с компенсациями!):**
   - **Шаг 4.1 (GitOps / IaC):** генерация декларативного PR/манифеста тенанта в Git (`tenants/<region>/<tenant_id>.yaml`) → **Terraform** + **ArgoCD** создают инфраструктуру:
     - *Standard:* запись в `tenants`, RLS-контекст, S3-префикс, ClickHouse row policy.
     - *Business:* + отдельная PostgreSQL схема, DB-роль, KMS DEK.
     - *Enterprise:* + выделенный RDS/PostgreSQL инстанс, K8s namespace, NetworkPolicies, Kafka топики + ACL, S3 бакет, BYOK KMS.
   - **Шаг 4.2 (IAM / Keycloak):** создание Organization (или Realm для Enterprise), настройка SAML/OIDC IdP федерации, привязка RBAC-ролей, создание первого `Tenant Admin` (с принудительным MFA).
   - **Шаг 4.3 (Secrets / Vault):** инициализация изолированного пути `secret/tenants/<tenant_id>/*`, безопасная загрузка API-ключей локального PSP/карт, выпуск M2M `client_id/client_secret`.
   - **Шаг 4.4 (Edge / API Gateway + TLS):** регистрация маршрута/кастомного домена (`taxi.partner.com`), авто-выпуск TLS-сертификата (ACME / cert-manager), установка per-tenant rate limits и квот.
   - **Шаг 4.5 (Config & Feature Flags):** загрузка тарифов по умолчанию, брендинга, геозон PostGIS, включение feature flags в Unleash.
   - **Шаг 4.6 (Observability Provisioning):** создание tenant org в Grafana/Loki (`X-Scope-OrgID: <tenant_id>`), авто-деплой шаблонного SLO-дашборда, правил алертинга и FinOps-тегов (`cost_center=<tenant_id>`).
5. **Автоматический Smoke-Test & Isolation Verification:** прогон синтетического теста (логин → расчёт цены → тестовый заказ → **негативный тест cross-tenant isolation**: попытка прочитать чужой `booking_id` должна вернуть `403/404`!).
6. **Активация (Go-Live):** статус `ACTIVE`, welcome-письмо с временной ссылкой активации, публикация `TenantActivated` в Kafka.
7. **Компенсация при сбое (Rollback):** если любой шаг (напр. 4.4 или smoke-test) упал после ретраев, Temporal автоматически запускает обратные шаги (удаляет DNS/Gateway route, Vault secret, Keycloak org, БД/схему), чтобы не оставалось «осиротевших» полусозданных тенантов.
8. **Offboarding (Деактивация):** предусмотрен и обратный workflow: отзыв JWT/API-ключей → `read-only` 30 дней → экспорт данных партнёру → удаление/crypto-shredding ключей KMS (с сохранением обезличенной налоговой отчётности на 5–7 лет).

---

### 3.5. Система мониторинга мультитенантного окружения

Строится как логическое расширение стека из [Task2](../Task2/ADR-002-event-driven-architecture.md) (Prometheus + Thanos, Loki, Tempo, Grafana, Alertmanager, OpenTelemetry), с учётом **трёх главных проблем мультитенантности**:

#### 1. Защита от взрыва кардинальности (Cardinality Explosion) в Prometheus
Если на платформе 5 000+ Standard-тенантов и повесить `tenant_id` label на каждую гистограмму (с 15 buckets × 50 эндпоинтов × 8 сервисов), получится **миллиарды time series** → OOM Prometheus!
- **Решение (двухуровневые метрики):**
  - В **Prometheus** на детальных гистограммах используем label `tenant_tier` (`standard`/`business`/`enterprise`), а точный `tenant_id` — **только** для:
    1. выделенных **Enterprise / top-N** тенантов (allowlist ~50–100 крупных партнёров);
    2. лёгких **счётчиков (counters)** без эндпоинт-бакетов (`gofuture_tenant_requests_total`, `gofuture_tenant_errors_total`, `gofuture_tenant_rate_limited_total`).
  - Детальную аналитику по **всем** 5 000+ тенантам (latency p95/p99 per endpoint, usage/billing metering) агрегируем из OTel access events в **ClickHouse** (у которого нет проблемы высокой кардинальности!).

#### 2. Строгая изоляция логов, трейсов и дашбордов
- **Grafana Loki:** нативная мультитенантность через заголовок **`X-Scope-OrgID: <tenant_id>`** (OTel Collector / Fluent Bit автоматически раскладывает логи в поток нужного тенанта; один партнёр физически не может сделать LogQL-запрос в чужие логи).
- **Grafana Tempo:** поддержка `X-Scope-OrgID` для трейсов партнёрских API-запросов (без внутренних платформенных секретов).
- **Grafana / Partner Portal:** отдельные Grafana Organizations (или встроенные read-only дашборды через Partner Portal с JWT-прокси и принудительным фильтром `tenant_id`).

#### 3. Специфичные multi-tenant метрики, алерты и FinOps

| Категория | Метрика | Назначение |
|---|---|---|
| **Per-Tenant SLO** | `tenant_availability_ratio`, `tenant_booking_p95_ms`, `tenant_error_budget_remaining` | Контроль договорных SLA по каждому крупному партнёру (99,99% для Enterprise / 99,95% для Standard). |
| **Noisy Neighbor** | `tenant_rate_limit_dropped_total` (429), `tenant_db_query_time_ratio`, `tenant_kafka_bytes_in_rate`, `tenant_active_ws_connections` | Автоматическое выявление партнёра, съедающего общие ресурсы; сигнал к авто-троттлингу или предложению апгрейда на тир `Business`/`Enterprise`. |
| **Security / Isolation** | `security_cross_tenant_denied_total`, `rls_context_missing_errors_total`, `iam_failed_sso_logins_total` | **Критичный P0-алерт** при любой попытке cross-tenant доступа или ошибке установки `app.current_tenant_id`! |
| **Onboarding Health** | `tenant_onboarding_duration_seconds`, `tenant_onboarding_failed_total` | Контроль автоматизации подключения партнёров. |
| **FinOps / Chargeback** | `kubecost_namespace_cost_usd` (Silo) + usage metering из ClickHouse (API calls, поездки, ГБ S3/ClickHouse, SMS/push, ML inference calls) | Точный расчёт себестоимости каждого тенанта, маржинальности и выставления счетов (вклад в цель `−40%` затрат). |

---

## 4. Альтернативы

| Область | Альтернатива | Почему отклонили |
|---|---|---|
| **Изоляция данных** | **Чистый Silo** (отдельный K8s и БД каждому партнёру) | Непомерные расходы и операционный кошмар при сотнях/тысячах малых партнёров и B2B-клиентов; провал цели снижения затрат на 40%. |
| **Изоляция данных** | **Чистый Pool** (общая таблица без RLS, только `WHERE tenant_id` в ORM) | Одна ошибка разработчика (забытый фильтр в Django/SQLAlchemy) = массовая утечка данных между конкурентами; банки и регуляторы требуют физическую изоляцию + BYOK. |
| **IAM** | **Auth0 / AWS Cognito** (SaaS) | Cognito не работает в РФ (152-ФЗ) и ограничен по сложному enterprise SAML/RBAC; Auth0 очень дорог на миллионах B2C-пользователей. Self-hosted **Keycloak** переносим в любое облако (AWS + Yandex Cloud) и open-source. |
| **IAM (Keycloak)** | **Отдельный Realm на каждого из 5 000 партнёров** | Известное ограничение Keycloak: > 500–1 000 реалмов резко раздувают память, кэш и время старта. **Organizations** для Pool/Bridge + отдельный Realm только для Enterprise решает проблему. |
| **Онбординг** | **Ручные скрипты / Jira-тикеты в Infra-команду** | Не масштабируется, человеческие ошибки (забытая ACL или RLS), запуск растягивается на недели/месяцы вместо 15–45 минут. |

---

## 5. Компромиссы и риски

| Компромисс / Риск | Последствие | Мера митигации |
|---|---|---|
| **Поддержка 3 моделей изоляции (Pool/Bridge/Silo)** | Сложнее миграции схем БД (нужно накатывать миграции на 1 общую БД + N схем + M выделенных БД) | Единый автоматизированный runner миграций (Flyway/Alembic + ArgoCD PreSync hooks), canary-прогон на `sandbox` и одном тестовом тенанте, обратная совместимость `Expand-Contract`. |
| **Оверхед PostgreSQL RLS** | +2–5% CPU на проверку политики и риск неоптимальных планов запросов | Обязательный составной индекс `(tenant_id, ...)` на всех таблицах Pool-тира + регулярный `EXPLAIN ANALYZE` в CI/нагрузочных тестах. |
| **Connection Pooling (PgBouncer) + `SET LOCAL`** | В `transaction pooling` режиме `SET` (без `LOCAL`) может «протечь» на следующий запрос другого тенанта! | Использовать **строго `SET LOCAL`** внутри транзакции + `DISCARD ALL` при возврате в session mode + автоматический интеграционный тест утечки контекста в CI. |
| **Миграция партнёра между тирами (`Standard → Enterprise`)** | Когда малый партнёр вырастает и просит выделенную БД, данные нужно перенести без простоя | Тот же паттерн Zero-Downtime из Task 1: Debezium CDC с фильтром `tenant_id` → выделенная БД → reconciliation → переключение `isolation_mode` в `Tenant Config` / JWT. |
| **Сложность Keycloak HA + SSO интеграций** | Неверно настроенный SAML IdP партнёра заблокирует вход его сотрудникам | Self-service валидатор SAML/OIDC в Sandbox, «аварийный» локальный break-glass аккаунт (с WebAuthn MFA), локальный JWKS-кэш на API Gateway. |
