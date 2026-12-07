# Task 3. Высокая нагрузка, Multi-Region, Failover и безопасность

## Содержание директории

| Файл | Описание |
|---|---|
| [ADR-003-multi-region-and-security.md](ADR-003-multi-region-and-security.md) | Архитектурное решение: обоснование выбора 4 активных регионов + DR, модель репликации данных, геомаршрутизация, план failover/failback, таблица сценариев отказа, обоснование инструментов защиты и стратегия комплаенса |
| [c2-security-changes.puml](c2-security-changes.puml) / [c2-security-changes.png](c2-security-changes.png) | Доработанная диаграмма C2 с внедрёнными инструментами защиты (**все изменения выделены красным цветом**) |
| [replication-scheme.puml](replication-scheme.puml) / [replication-scheme.png](replication-scheme.png) | Схема репликации данных между регионами с учётом Data Residency |
| [georouting-scheme.puml](georouting-scheme.puml) / [georouting-scheme.png](georouting-scheme.png) | Схема геомаршрутизации пользователей к ближайшему региону (GeoDNS + Anycast + Region Pinning) |
| [c4-failover.puml](c4-failover.puml) / [c4-failover.png](c4-failover.png) | C4-диаграмма аварийного переключения (failover) с точками отказа и резервными маршрутами |

> **Примечание для ревьюера:** все добавленные/изменённые элементы безопасности и аварийного переключения выделены **красным цветом** (`#C62828` / `#FFEBEE`).

## Доработанная C2: безопасность (изменения выделены красным)

![C2 Security Changes](c2-security-changes.png)

## Схема репликации данных между регионами

![Схема репликации](replication-scheme.png)

## Схема геомаршрутизации

![Схема геомаршрутизации](georouting-scheme.png)

## C4-диаграмма аварийного переключения (Failover)

![Failover C4](c4-failover.png)
