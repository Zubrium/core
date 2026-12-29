## Purpose

Определяет действующие требования и границы контракта «Core v2 — целевой контракт».

## Детальные требования

### Core v2 — целевой контракт

Версия v1.4.0-rc.6 служит базой для сравнения производительности. Модуль github.com/Zubrium/core/v2 предоставляет один Runtime и группы Identity, Sessions, Files, Data, Coordinator. Хост выдаёт ограниченные capabilities. Обработчики преобразуют вход, вызывают application и отображают ошибки. Сборка зависимостей отделена от настроек. Слой domain определяет порты. Application не импортирует infrastructure.

#### Хранение

В infrastructure остаются db, storage, cache и identity. Общие репозитории используют GORM Raw/Exec с параметрами. Малые адаптеры отвечают за различия SQL и драйверов. SQLite, FS и автономные команды используют storage/lock.

Новая установка начинает версии документов и контрактов с 1. В корне migrations остаются atlas.hcl, schema и три истории с 001_init.sql и atlas.sum. До записи сверять общий format_id, историю и отпечаток диалекта. Ошибка несовместимости останавливает запуск. Автосброс и импорт прежних поколений запрещены. Перенос между СУБД одного поколения сохраняет источник, идентификаторы и монотонность ревизий.

#### Конкурентность

db/ephemeral шардирует по владельцу, namespace и scope. Один Batch атомарен в одном шарде. Индекс ключей обеспечивает keyset pagination. Селекторы компилируются один раз, пустой фильтр не требует декодирования. Ограниченный индекс expiry будит общий планировщик. При заполнении сначала освобождать истёкшие записи. Бюджет включает индексы. Сохраняются CAS, защита от ABA и изоляция поколений.

Persistent-сессии получают явный интервал продления меньше idle TTL и больше нуля. Каждая проверка читает авторитетные права, credential, отзыв и сроки. Продление атомарно и ограничено абсолютным сроком. Погрешность простоя ограничена интервалом. Отказ БД закрывает доступ.

Кеш хеширует при записи, предоставляет Reader без копирования и защитную копию Bytes. Intact проверяет целостность явно. Буфер учитывается один раз до вытеснения и закрытия последнего читателя. При нехватке бюджета читать поток напрямую после проверки прав.

#### Ресурсы

Critical резервирует heartbeat, renewal, fencing и completion. Interactive обслуживает пользовательские операции. Background уступает первым при насыщении без голодания. Явные ограничения параллелизма, очереди и ожидания действуют для каждого класса. Переполнение возвращает ErrOverloaded до запуска операции. Учитывать отмену и shutdown. Серверные СУБД резервируют соединения, SQLite сохраняет одного writer. Повторы ограничены безопасными операциями.

Метрики, события и трассировку получает хост через нейтральные интерфейсы. Ограничить кардинальность. Исключить секреты, пользовательские данные и SQL-параметры.

Persistent session renewal is configured by `SessionRenewInterval`, strictly
positive and shorter than `SessionIdleTTL`. `last_seen_at` records the last
renewal. Requests before the interval still read the authoritative credential
and principal without acquiring a SQL writer. At the interval, a guarded
update renews the idle deadline up to the absolute deadline. Revoked or
expired sessions cannot be renewed.

The shared SQL admission budget is configured by `RuntimeConfig.Resources`.
Critical and interactive reservations must be positive. Background receives a
reservation or a share of the remaining capacity. Each class has explicit
concurrency, queue and wait bounds. A weighted scheduler grants shared slots;
shutdown and cancellation wake waiters. The PostgreSQL listener uses a
separate connection. SQLite uses a second scheduler with one non-preemptible
writer and the same queue and wait bounds. Coordinator lease renewal, fencing,
completion and persistent session renewal use Critical admission. Claims and
maintenance use Background admission. Ordinary SQL requests use Interactive.

## Requirements

### Requirement: Core v2 — целевой контракт

Система MUST обеспечивать следующее поведение: Core прекращает запуск до записи и не выполняет автоматический сброс. Полный контракт и ограничения приведены в разделе «Детальные требования».

#### Scenario: Проверка контракта

- **WHEN** Запуск получает несовместимый формат данных
- **THEN** Core прекращает запуск до записи и не выполняет автоматический сброс
