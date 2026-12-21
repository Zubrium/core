# Архитектура

Core разделён на доменные контракты, сценарии приложения, инфраструктурные адаптеры и публичный фасад.

```mermaid
flowchart TD
  Host["Хост / composition root"] --> Facade["presentation"]
  Facade --> App["application"]
  App --> Domain["domain"]
  Facade --> Infra["infrastructure"]
  Infra --> Domain
  Infra --> DB["PostgreSQL / SQLite / MariaDB"]
  Infra --> Objects["S3 / FS"]
```

Хост регистрирует собственные операции и выдаёт scoped capabilities. Core хранит состояние, но не знает бизнес-типов движков и workers.

[Целевая спецификация архитектуры](/spec/core-architecture) содержит инварианты и границы слоёв.
