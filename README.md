# QueueInteraction · ДЗ-12

CSV Lab проверяет CSV через RabbitMQ. Сервис A (FastAPI) принимает задачу, резервирует одну проверку из общей квоты и публикует отчёт. Сервис B (Worker) считает строки, дубликаты и пропуски. Пользователь получает отчёт через HTTP и может его отозвать. В этом случае проверка возвращается в квоту.

## Запуск и проверка

Запустите Docker Compose v2 из корня ветки `lecture-12`. Если запущено ДЗ-10, сначала освободите порты 8000 и 15672. Имя проекта ДЗ-12 — `queueinteraction12`, поэтому очереди и тома двух версий разделены.

```bash
docker compose up --build -d --wait
docker compose run --rm tests
docker compose run --rm tests python tests/smoke.py http://api:8000
```

Откройте [CSV Lab](http://localhost:8000/), нажмите **Подставить пример**, затем **Проверить CSV**. [Пример](examples/job.json) даёт 4 строки, 1 дубликат и 2 пропуска, по одному в `email` и `city`. Worker имитирует длительную проверку задержкой 2,5 секунды. В [Swagger UI](http://localhost:8000/docs) можно проверить квоту и отменить задачу. В [RabbitMQ Management](http://localhost:15672/#/queues) логин и пароль `queue_demo`.

```bash
curl -i -H "Content-Type: application/json" --data-binary @examples/job.json http://localhost:8000/jobs
curl http://localhost:8000/quota
```

В ответ на `POST /jobs` придут `202 Accepted`, заголовок `Location: /jobs/{id}` и JSON с `id` и `status: ACCEPTED`. Подставьте этот UUID вместо `JOB_ID`.

```bash
curl http://localhost:8000/jobs/JOB_ID
curl -X DELETE http://localhost:8000/jobs/JOB_ID
curl http://localhost:8000/jobs/JOB_ID
```

<details>
<summary>Полный пример PowerShell</summary>

```powershell
$api = 'http://localhost:8000'
$job = Invoke-RestMethod "$api/jobs" -Method Post -ContentType application/json -InFile examples/job.json
$url = "$api/jobs/$($job.id)"
$job
Start-Sleep -Seconds 5
Invoke-RestMethod $url | ConvertTo-Json
Invoke-RestMethod "$api/quota"
Invoke-RestMethod $url -Method Delete
Start-Sleep -Seconds 2
Invoke-RestMethod $url
Invoke-RestMethod "$api/quota"
```

</details>

| Что проверить | Как воспроизвести | Что увидит клиент |
|---|---|---|
| Успех | Отправить пример | `DONE`, `result`, `completedAt`. Одна единица переходит из `reserved` в `spent` |
| Ошибка до старта саги | Передать `{"csv":"a,a"}` | `422`, задача не создаётся |
| Ошибка после резерва | Передать `{"csv":"a,b"}`, только заголовок | `202`, затем `FAILED` с причиной `CSV has no data rows`. Резерв освобождён |
| Отмена или отзыв | Вызвать `DELETE /jobs/{id}` во время обработки или после `DONE` | `202`, доступ закрыт сразу. После компенсации `CANCELLED`, квота восстановлена |
| Нет свободных проверок | Задать `JOB_QUOTA=0` при первом запуске с чистой БД | `FAILED` с причиной `Quota exhausted`. Задача в B не отправляется |

`GET /quota` показывает `capacity`, `reserved`, `spent` и `available = capacity − reserved − spent`. Учебная квота едина для всех клиентов. По умолчанию это 100 проверок. `JOB_QUOTA` задаёт начальную ёмкость один раз. Повторный запуск сохраняет баланс. Неизвестный UUID возвращает `404`. Успешные ответы `GET /quota` и `GET /jobs/{id}` содержат `Cache-Control: no-store`, чтобы кеши не выдавали устаревший баланс или отозванный отчёт. Остановка с сохранением данных — `docker compose down`.

## Сага, outbox, идемпотентность

### Оркестрация

У саги два участника, API и Worker. API уже отвечает за доступ к отчёту и квоту, поэтому он же определяет следующий шаг и запускает компенсации. У операции три развилки — нехватка квоты, ошибка проверки и отмена клиентом до или после публикации. Оркестрация позволяет проверять все переходы в [одном месте](queue_interaction/saga.py), а Worker знает только о подготовке и аннулировании отчёта.

```mermaid
sequenceDiagram
    actor C as Клиент
    participant A as API · оркестратор
    participant Q as RabbitMQ
    participant B as Worker
    C->>A: POST /jobs
    A->>A: TX · задача ACCEPTED + outbox JobCreated
    A-->>C: 202 + Location после COMMIT
    A->>Q: JobCreated
    Q->>A: results
    alt Квота исчерпана
        A->>A: TX · FAILED + outbox JobRejected
    else Есть свободная проверка
        A->>A: TX · резерв + RESERVED + outbox QuotaReserved
        A->>Q: QuotaReserved
        Q->>B: tasks
        alt Есть строки данных
            B->>B: TX · отчёт PREPARED + outbox JobCompleted
            B->>Q: JobCompleted
            Q->>A: results
            A->>A: TX · PROCESSED + outbox ReportReady
            A->>Q: ReportReady
            Q->>A: results
            A->>A: TX · списание + DONE + outbox ReportPublished
            C->>A: GET /jobs/id
            A-->>C: Отчёт
        else Проверка отклонена
            B->>B: TX · FAILED + outbox JobFailed
            B->>Q: JobFailed
            Q->>A: results
        end
        opt JobFailed или DELETE после резерва
            A->>A: TX · COMPENSATING + outbox CancellationRequested
            A->>Q: CancellationRequested
            Q->>B: tasks
            B->>B: TX · INVALIDATED + outbox ReportInvalidated
            B->>Q: ReportInvalidated
            Q->>A: results
            A->>A: TX · возврат квоты + финальный статус и outbox
        end
    end
```

Каждая `TX` — отдельная локальная транзакция PostgreSQL. Стрелки в RabbitMQ означают работу релея после коммита. У A и B отдельные схемы `api` и `worker` в одном экземпляре PostgreSQL. Во время выполнения саги сервисы обмениваются сообщениями, каждый пишет только в свою схему.

| Шаг | Локальная транзакция | Событие-факт | Компенсация | Видимое состояние |
|---|---|---|---|---|
| 1. Принять CSV | A создаёт задачу и запись outbox | `JobCreated` | До резерва очистить CSV и закрыть задачу. При отказе в квоте сохранить причину | `ACCEPTED` |
| 2. Зарезервировать проверку | A условно увеличивает `reserved`, меняет статус, переносит CSV в outbox | `QuotaReserved` | После подтверждения B уменьшить `reserved` на 1 | `RESERVED` |
| 3. Проверить CSV | B сохраняет отчёт или причину ошибки и запись outbox | `JobCompleted` или `JobFailed` | B очищает данные отчёта и оставляет отметку `INVALIDATED`, в том числе для запоздалой задачи | В B `PREPARED` или `FAILED`, в API пока `RESERVED` |
| 4. Подготовить публикацию | A сохраняет закрытую копию отчёта и запись outbox | `ReportReady` | Очистить копию и время завершения | `PROCESSED`, результат ещё скрыт |
| 5. Опубликовать | A переносит единицу из `reserved` в `spent`, открывает отчёт и пишет outbox | `ReportPublished` | Отозвать доступ и вернуть списание в резерв, затем выполнить компенсации шагов 4–1 | `DONE`, отчёт доступен |

`DELETE` до резерва сразу даёт `CANCELLED`. После резерва A переводит задачу в `COMPENSATING` и отправляет `CancellationRequested`. B аннулирует отчёт и отвечает `ReportInvalidated`. Только после этого A освобождает резерв. Для ошибки итогом будет `FAILED` и `JobRejected`, для отмены — `CANCELLED` и `JobCancelled`. Отзыв закрывает дальнейшую выдачу отчёта, но уже скачанную копию удалить у клиента невозможно.

В `tasks` идут `QuotaReserved` и `CancellationRequested`. В `results` идут ответы B и события самого A, включая `JobCreated` и `ReportReady`, которые запускают следующие локальные транзакции. Терминальные уведомления A регистрирует в `processed` для истории. Короткие промежуточные состояния могут пройти между двумя опросами HTTP.

### Transactional outbox

В ДЗ-10 есть две точки двойной записи.

- [B, worker.py, строки 37–53](https://github.com/luvairo-m/QueueInteraction/blob/a10ef9c2ef5fa71af340c7dead28608ad024e43b/queue_interaction/worker.py#L37-L53) сначала выполнял `store.save`, затем `publish` для `JobCompleted`. При сбое между действиями файл уже есть, события ещё нет. Повторная доставка задачи помогала восстановить отправку. При сбое после публикации до ACK получался дубль.
- [A, api.py, строки 105–119](https://github.com/luvairo-m/QueueInteraction/blob/a10ef9c2ef5fa71af340c7dead28608ad024e43b/queue_interaction/api.py#L105-L119) регистрировал задачу в памяти и вызывал `publish_confirmed`. При потере подтверждения удалял задачу, хотя брокер мог принять сообщение.

В ДЗ-12 факт и исходящее событие записываются **в одной транзакции на одном соединении**. К примеру, [B](queue_interaction/worker.py) вставляет строку `reports` и вызывает [enqueue](queue_interaction/db.py) до выхода из контекста соединения. Если запись outbox не удалась, откатятся и отчёт, и отметка входящего сообщения. HTTP 202 теперь означает, что A зафиксировал задачу и `JobCreated` в PostgreSQL. При временной недоступности брокера после старта можно продолжать принимать задачи.

```mermaid
flowchart TD
    Input["Входящее сообщение"] --> Claim
    subgraph TX["Одна транзакция PostgreSQL у получателя"]
        Claim{"Новая запись processed?"}
        Claim -->|Да| Fact["Изменить jobs и quota в A или reports в B"]
        Fact --> Event["INSERT в локальную outbox"]
        Event --> Commit["COMMIT"]
        Claim -->|Дубль| Commit
    end
    Commit --> Ack["ACK входящего сообщения"]
    Commit --> Poll["Релей выбирает неопубликованную строку"]
    Poll --> Publish["RabbitMQ · publish с тем же message_id"]
    Publish --> Confirm{"Получен publisher confirm?"}
    Confirm -->|Да| Mark["UPDATE published_at и COMMIT"]
    Confirm -->|Нет| Retry["Откат транзакции релея"]
    Publish -. Сбой до отметки .-> Retry
    Retry --> Poll
```

[Схема outbox и processed](queue_interaction/schema.sql) одинакова в обоих сервисах. [Таблицы A](queue_interaction/api.sql) и [таблица B](queue_interaction/worker.sql) хранят бизнес-состояние.

| Поле outbox | Тип | Значение |
|---|---|---|
| `id` | UUID, PK | Уникальный идентификатор события, он же AMQP `message_id` |
| `job_id` | UUID | Общий идентификатор саги, в JSON это `id` |
| `event_type` | text | Имя контракта, в AMQP это `type` |
| `destination` | text | Очередь для отправки |
| `payload` | jsonb | Содержимое сообщения |
| `created_at` | timestamptz | Время добавления |
| `published_at` | timestamptz, nullable | Время отметки после подтверждения |

[Релей](queue_interaction/broker.py) работает отдельным потоком в каждом сервисе.

1. В новой транзакции читает одну строку с `published_at IS NULL` по `created_at, id` с блокировкой `FOR UPDATE SKIP LOCKED`. При пустой выборке ждёт 250 мс.
2. Отправляет persistent-сообщение в durable-очередь с `mandatory=True` и publisher confirms. Блокировка сохраняется до ответа брокера.
3. После подтверждения записывает в `published_at` время выполнения `UPDATE` через `clock_timestamp()` и фиксирует транзакцию. При потере соединения неподтверждённая строка остаётся для повтора.
4. Если процесс погиб после публикации до коммита отметки, при перезапуске уйдёт тот же `message_id`. Это доставка **at-least-once**.

### Идемпотентность

Перед открытием транзакции получатель проверяет тип события, UUID сообщения и содержимое JSON. Например, PostgreSQL не принимает нулевой символ в тексте и ключах JSONB. Обработчик отклоняет такое сообщение без повторной постановки в очередь, чтобы ошибка данных не блокировала последующие доставки.

Ключ доставки — `(consumer, event_id)`, первичный ключ `processed`. В [dispatch](queue_interaction/broker.py) сначала выполняется `INSERT ... ON CONFLICT DO NOTHING`. Если вставлено ноль строк, повтор пропускается. Обработчик и регистрация доставки фиксируются вместе. ACK отправляется после успешного выхода из транзакции. При сбое до коммита соединение закрывается, и RabbitMQ может доставить сообщение снова.

| Повтор | Бизнес-эффект |
|---|---|
| A получает `JobCompleted` дважды | Только из `RESERVED` можно перейти в `PROCESSED`. Появляется один `ReportReady`. Повтор не меняет отчёт и `completedAt` |
| A получает `JobFailed` дважды | Один переход из `RESERVED` в `COMPENSATING`. Повтор ошибки или `ReportInvalidated` не возвращает квоту второй раз |
| A получает запоздалый результат после отмены | Блокировка строки задачи и проверка статуса не дают вновь открыть отчёт. При конкуренции успеха и ошибки принимается первый допустимый переход |
| B получает повторную задачу | B отправляет `JobCompleted` и `JobFailed` в `results`. Сам B читает `tasks`. Повтор `QuotaReserved` отсекается по идентификатору события и PK `reports.job_id`. Повторная публикация сохранённого события — обязанность релея |
| B получает отмену раньше задачи | UPSERT создаёт отметку `INVALIDATED`. Опоздавшая задача не перезапишет её. Повторная отмена не создаст второе подтверждение |
| Событие результата ошибочно попало в `tasks` | У B нет такого входного контракта. Сообщение отклоняется без повторной постановки |

Защита по статусу и уникальному `job_id` действует и при новом `event_id` для того же шага. Повтор самого HTTP POST создаёт новую задачу с новым UUID. Блокировка общей квоты реализована условным `UPDATE`, поэтому два запроса не смогут занять последнее место одновременно.

## Проверка трёх уровней

### Уровни 1 и 2. Повторы и сбой релея

[Восемь интеграционных тестов](tests/test_saga.py) запускаются командой `docker compose run --rm tests` после сборки. Тесты создают временную базу со случайным именем на экземпляре PostgreSQL из Compose и отдельную эксклюзивную очередь RabbitMQ. Для запуска используется учебная роль с правом создания базы.

- `test_completed_twice_one_charge_and_revocation` проверяет повтор результата, неизменность времени, одно списание и отзыв.
- `test_failed_twice_one_refund` проверяет повтор ошибки и однократное освобождение резерва.
- `test_last_slot_is_reserved_once` запускает две конкурирующие заявки на последнее место.
- `test_early_cancellation_and_late_task` проверяет отмену до резервирования и запоздалую доставку в B.
- `test_cancel_before_publication_ignores_late_results` проверяет отмену после подготовки отчёта. Поздние события не открывают доступ и не списывают квоту.
- `test_invalid_deliveries_do_not_block_next_message` отправляет некорректные сообщения и проверяет, что оба сервиса обработают следующие за ними корректные сообщения.
- `test_rollback_includes_processed_and_outbox` прерывает обработку до COMMIT и проверяет откат всех трёх записей и успешный повтор.
- `test_relay_crash_after_publish_before_mark` запускает релей в дочернем процессе и завершает его через `os._exit(17)` сразу после настоящего publisher confirm. У строки остаётся `published_at IS NULL`. Новый запуск релея публикует вторую копию. Тест получает из RabbitMQ два сообщения с одним UUID и вызывает тот же обработчик A, который разбирает сообщение и отправляет ACK в приложении. Проверяются время отметки, один `ReportReady` и одно списание.

[Три сквозных теста](tests/smoke.py) используют работающий HTTP API. На время проверки нужна одна свободная единица квоты и отсутствие параллельных изменений баланса. Скрипт проверяет 404, 422, 202, Location, запрет кеширования, ошибку B, результат из примера, отмену до и после публикации и восстановление исходного баланса. В истории остаются тестовые задачи.

Для проверки недоступности брокера после старта выполните `docker compose stop rabbitmq`, отправьте пример и проверьте `ACCEPTED`. Следующий запрос покажет `JobCreated` без отметки публикации.

```bash
docker compose exec postgres psql -U queue_demo jobs -c "SELECT job_id, event_type, published_at FROM api.outbox WHERE published_at IS NULL"
docker compose start rabbitmq
```

После восстановления брокера тот же UUID дойдёт до `DONE`. Командой `docker compose restart api worker` можно проверить сохранность отчёта после перезапуска обоих приложений.

### Уровень 3. Kubernetes

[Семь манифестов Kompose](k8s/generated/) получены из исходного Compose ДЗ-10. [Инструкция и таблица ручных правок](k8s/README.md) объясняют порты Service, пробы, замену `depends_on` и внешний доступ. Для ДЗ-12 используется `kubectl apply -k k8s`. Проверка проведена в локальном kind, включая сквозной тест через `port-forward`.

## Ограничения демонстрации

Проект предназначен для локального запуска. Нет аутентификации, индивидуальных балансов, автоматического удаления истории, DLQ и тайм-аута саги. Пока B недоступен, отмена после резерва ждёт его подтверждения. Отзыв отчёта закрывает HTTP-доступ, но содержимое старых событий остаётся в outbox, включая исходный CSV. Используйте учебные данные. Для постоянной эксплуатации понадобятся разграничение доступа, хранение секретов и сроки очистки таблиц.

## Использование LLM

Автор выбрал сценарий с резервированием квоты и публикацией отчёта, ветку `lecture-12` и все три уровня. Codex проанализировал ДЗ-10, изменил Python-код и интерфейс, добавил PostgreSQL, релей, обработчики, тесты, схемы и документацию, выполнил конвертацию и проверку в Docker Compose и kind. Исходные YAML сгенерировал Kompose. Правки поверх генерации агент оформил в Kustomize. Отдельных ручных правок автора в этом сеансе не было.

<details>
<summary>Итоговые промпты</summary>

Первый запрос сопровождался условием ДЗ-12 и критериями приёмки.

> Привет! Проанализируй действующий код в репозитории QueueInteraction. Правда ли что на его основе можно выполнить следующее задание.

В приложенном условии требовались таблица саги из трёх и более шагов с компенсациями, схема и обоснование выбора координации, разбор двойной записи ДЗ-10, outbox и идемпотентность. Дополнительные уровни включали обработку повторов с тестом, транзакционную запись в БД с тестом падения релея и конвертацию Compose в Kubernetes.

Запрос на реализацию

> Давай тогда создадим отдельную ветку для ДЗ-12 и выполним задание полностью, включая все три дополнительных уровня. За основу возьмём предложенный тобой сценарий с резервированием квоты и публикацией отчёта. Создай ветку lecture-12 и работай в ней. После выполнения проверь работоспособность и полное выполнение требований домашнего задания (включая написание кода).

Запрос на итоговую проверку

> Проведи итоговое ревью и сразу поправь замечания.

</details>
