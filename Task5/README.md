# Task 5. Мультитенантная платформа, IAM (RBAC + SSO), онбординг партнёров и мониторинг

> **Примечание:** в тексте задания заголовок `Task5` продублирован как «Проектируем систему мониторинга», по содержанию задача касается проектирования мультитенантной платформы для быстрого запуска партнёров с изоляцией данных, IAM/RBAC/SSO, автоматическим онбордингом и мультитенантным мониторингом.

## Содержание директории

| Файл | Описание |
|---|---|
| [ADR-005-multitenancy-and-iam.md](ADR-005-multitenancy-and-iam.md) | Архитектурное решение: гибридная модель изоляции данных (Pool/Bridge/Silo), кастомизация и self-service API, IAM (Keycloak + OPA + SSO SAML/OIDC), автоматизированный онбординг (GitOps + Temporal), multi-tenant мониторинг и FinOps, **таблица ролей и уровней доступа к данным** |
| [c2-multitenancy-iam.puml](c2-multitenancy-iam.puml) / [c2-multitenancy-iam.png](c2-multitenancy-iam.png) | Диаграмма C2: мультитенантная платформа с IAM-системой, изоляцией данных, контуром онбординга и multi-tenant мониторингом |
| [onboarding-flow.puml](onboarding-flow.puml) / [onboarding-flow.png](onboarding-flow.png) | Диаграмма потоков данных (sequence / C3-уровень): автоматизированный процесс онбординга нового партнёра (с компенсацией при сбое провижининга) |

## Диаграмма C2: мультитенантная платформа, IAM и мониторинг

![C2 Multitenancy & IAM](c2-multitenancy-iam.png)

## Потоки данных: автоматизированный онбординг нового партнёра

![Onboarding Flow](onboarding-flow.png)
