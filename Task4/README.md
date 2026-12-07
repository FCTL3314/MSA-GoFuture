# Task 4. Единая Data & ML платформа, BI-пайплайн и качество данных

> **Примечание:** в тексте задания заголовок `Task4` продублирован как «Проектируем систему мониторинга», по содержанию задача касается проектирования платформы сбора, обработки и анализа данных для ML-моделей и BI-инструментов + обеспечения качества данных.

## Содержание директории

| Файл | Описание |
|---|---|
| [ADR-004-data-ml-platform.md](ADR-004-data-ml-platform.md) | Архитектурное решение: Lakehouse-архитектура (Medallion Bronze/Silver/Gold), сбор данных из всех 8 микросервисов, Feature Store, ML-платформа (dynamic pricing, demand forecasting, fraud detection), BI-интеграция (DataLens), PII-маскирование / Data Residency и **механизмы обеспечения качества данных (Data Quality)** |
| [c4-data-ml-pipeline.puml](c4-data-ml-pipeline.puml) / [c4-data-ml-pipeline.png](c4-data-ml-pipeline.png) | Диаграмма контейнеров C4 (C2): сквозной пайплайн данных от микросервисов до ML-платформы, BI-инструментов и контура Data Quality |

## Диаграмма C4: Data, ML и BI пайплайн

![C4 Data & ML Pipeline](c4-data-ml-pipeline.png)
