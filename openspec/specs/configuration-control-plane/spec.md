# configuration-control-plane Specification

## Purpose
Define the Core contract for registering, planning, applying and reading product configuration through an authenticated control plane.

## Requirements

### Requirement: Четыре метода

Core SHALL предоставлять Describe, Read, Plan и Apply.

#### Scenario: Четыре метода
- **WHEN** Crico запрашивает типы и схемы
- **THEN** Describe возвращает разрешённое описание выбранной системы

### Requirement: Чтение

Core SHALL различать источники actual, configuration и operation в Read.

#### Scenario: Чтение
- **WHEN** Клиент читает operation без права доступа к ресурсу
- **THEN** Core запрещает чтение результата

### Requirement: План

Core SHALL проверять граф и вызывать валидацию без изменения ресурсов.

#### Scenario: План
- **WHEN** План содержит цикл
- **THEN** Core возвращает диагностику без применения

### Requirement: Применение

Core SHALL применять один ресурс за вызов Apply после проверки прав и ревизии.

#### Scenario: Применение
- **WHEN** Два запроса меняют одну ревизию
- **THEN** Конкурирующий запрос не начинает внешний эффект

### Requirement: Файл

Core SHALL активировать конфигурацию после подтверждённого успеха обработчика.

#### Scenario: Файл
- **WHEN** Обработчик отклоняет изменение
- **THEN** Прежняя активная ссылка сохраняется

### Requirement: Подтверждение

Core SHALL хранить ограниченное по сроку подтверждение в persistent ModuleData.

#### Scenario: Подтверждение
- **WHEN** Ответ Apply потерян после записи результата
- **THEN** Read с source=operation возвращает известный результат

### Requirement: Повтор

Core SHALL отклонять повторное использование operation_id с другим содержимым.

#### Scenario: Повтор
- **WHEN** Клиент повторяет ID с другим запросом
- **THEN** Core возвращает конфликт без вызова обработчика

### Requirement: Неизвестный исход

Core SHALL запрещать повтор эффекта до сверки с продуктом.

#### Scenario: Неизвестный исход
- **WHEN** Подтверждение отсутствует после возможного эффекта
- **THEN** Core сообщает unknown и не повторяет изменение

### Requirement: Срок

Core SHALL отклонять применение по истёкшему разрешению.

#### Scenario: Срок
- **WHEN** Подтверждение удалено после истечения срока
- **THEN** Старый запрос не запускает изменение

### Requirement: Права

Core SHALL проверять текущие группы и уровни доступа через Identity.

#### Scenario: Права
- **WHEN** Право записи отозвано после Plan
- **THEN** Apply отклоняется

### Requirement: Protected transport and lifecycle
Core SHALL expose the four methods over an explicitly started, dedicated
HTTPS listener requiring verified client certificates and Core credentials.
Registration is frozen on successful start. Failed registration prevents start.
Core SHALL close the listener before closing its storage on Runtime shutdown.

#### Scenario: An untrusted client connects
- **WHEN** a client lacks a valid certificate or current Core credential
- **THEN** no resource description or operation is disclosed

### Requirement: Explicit configuration storage and limits
Core SHALL require a system identity, a signing key, bounded request sizes,
operation retention and plan lifetime. Configuration state SHALL use persistent
ModuleData and Core Files without new SQL migrations. Secret fields SHALL
be redacted from responses and logs, and stored configuration snapshots SHALL
not contain secret values.

#### Scenario: A secret changes
- **WHEN** a sensitive input changes
- **THEN** the plan detects the change without disclosing the value

### Requirement: Resource-scoped execution
A plan SHALL contain a stable address, type, desired value, dependency edges,
schema fingerprint and expected revision for each resource. References SHALL
be type checked against declared outputs. Apply SHALL resolve references from
confirmed configuration, verify the signed expiring permission and reserve
the resource before invoking the product. A crash or uncertain effect SHALL
leave a blocked operation until the product establishes the outcome.

#### Scenario: A response is lost
- **WHEN** Apply may have reached the product
- **THEN** Read operation returns a known receipt or unknown and no second
  external effect is started

#### Scenario: A dependency is not confirmed
- **WHEN** an output is referenced before its source is activated
- **THEN** Apply rejects the resource without calling its handler

### Requirement: Presentation layout
The public Go facade SHALL be imported from presentation/lib. Runtime
composition and capabilities SHALL live under presentation/lib, and HTTP
adapters under presentation/rpc. The presentation root SHALL contain only
directories. Consumers SHALL update their imports to the new paths.

#### Scenario: Public library import
- **WHEN** a product imports presentation/lib
- **THEN** it can start Runtime and register configuration without importing
  the transport or private composition packages.

### Requirement: Schema agreement
A product SHALL supply a JSON Schema matching the supported typed HCL field
mapping. Registration SHALL reject disagreement and reserved root names.
The public library SHALL provide a schema constructor for this supported subset.

#### Scenario: An incompatible schema is registered
- **WHEN** a schema differs from its declared field mapping
- **THEN** registration fails and the listener cannot start

### Requirement: Configuration file ownership
Core SHALL group each candidate configuration file in a managed FileSet
protected by the resource write group. The activated snapshot SHALL retain
both identifiers. A failure to establish membership SHALL prevent the
product handler from being called.

#### Scenario: Candidate file membership fails
- **WHEN** Core cannot add the candidate to its managed FileSet
- **THEN** the operation remains unknown and the product handler is not called

### Requirement: No-op verifies resolved inputs and current state
A no-op SHALL require the product's current state and the resolved dependency
outputs to match the last confirmed configuration. Apply SHALL recheck these
conditions before acknowledging a no-op.

#### Scenario: An upstream output changes after planning
- **WHEN** a dependency produces a different output before a planned no-op is applied
- **THEN** Core rejects the no-op and requires a new plan without invoking the product

#### Scenario: A product changes outside configuration
- **WHEN** the actual product state changes after a no-op was planned
- **THEN** Core rejects the no-op and requires a new plan

### Requirement: Reusable product contract acceptance
Core SHALL provide a reusable test suite for a product's configuration endpoint.
The suite SHALL verify registration, authorization revocation, CAS, and managed
file-set persistence using a disposable product fixture.

#### Scenario: A product runs the contract suite
- **WHEN** a product supplies a fresh isolated fixture for each case
- **THEN** the suite verifies successful and denied operations and confirms the stored snapshot

### Requirement: Safe product diagnostics
Product validation diagnostics SHALL include level error, an uppercase
machine-readable code and an optional structural field path. Core SHALL
replace invalid diagnostics with a generic code without returning their text.

#### Scenario: A product returns an unsafe diagnostic
- **WHEN** a diagnostic contains arbitrary text or an unsupported level
- **THEN** the plan fails with INVALID_PRODUCT_DIAGNOSTIC and omits the text

### Requirement: Product state changes invalidate plans
Apply SHALL compare the current product state with the state observed by
Plan before starting an effect. Product handlers SHALL use their own
revision checks to protect the subsequent mutation.

#### Scenario: An external writer changes a resource after planning
- **WHEN** Apply receives a permission issued for the previous product state
- **THEN** Core rejects it without invoking the product mutation

### Requirement: Native conditional product writes
Core SHALL pass the verified actual state to the product handler for an
effect. The handler SHALL use its native revision from this state when
conditionally writing the product, including creation with an absent state.

#### Scenario: An external writer races with Apply
- **WHEN** a product changes after Core verifies the signed plan
- **THEN** the product's conditional write rejects the stale revision without overwriting it
