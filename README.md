# QueueInteraction · ДЗ-12

CSV Lab проверяет CSV через RabbitMQ. Сервис A (FastAPI) принимает задачу, резервирует одну проверку из общей квоты и публикует отчёт. Сервис B (Worker) считает строки, дубликаты и пропуски. При отзыве отчёта сервис A возвращает списанную единицу квоты.

## Быстрый запуск

Нужны Docker Compose v2 и свободные порты 8000 и 15672. В ветке `lecture-12` запустите сервисы из корня проекта.

```bash
docker compose up --build -d --wait
```

В [CSV Lab](http://localhost:8000/) нажмите **Подставить пример**, затем **Проверить CSV**. После `202 Accepted` дождитесь `DONE`. В [примере](examples/job.json) 4 строки, 1 дубликат и 2 пропуска. Проверить квоту и отозвать отчёт можно в [Swagger UI](http://localhost:8000/docs).

[Проверка трёх уровней](#проверка-трёх-уровней) · [Примеры запросов](#примеры-запросов) · [Kubernetes](k8s/README.md)

## Сага, outbox, идемпотентность

### Оркестрация

У саги два участника, API и Worker. API уже отвечает за доступ к отчёту и квоту, поэтому он же определяет следующий шаг и запускает компенсации. У операции три развилки — нехватка квоты, ошибка проверки и отмена клиентом до или после публикации. Оркестрация позволяет проверять все переходы в [одном месте](queue_interaction/saga.py), а Worker знает только о подготовке и аннулировании отчёта.

| Шаг | Локальная транзакция | Событие-факт | Компенсация | Видимое состояние |
|---|---|---|---|---|
| 1. Принять CSV | A создаёт задачу и запись outbox | `JobCreated` | До резерва очистить CSV и закрыть задачу. При отказе в квоте сохранить причину | `ACCEPTED` |
| 2. Зарезервировать проверку | A условно увеличивает `reserved`, меняет статус, переносит CSV в outbox | `QuotaReserved` | После подтверждения B уменьшить `reserved` на 1 | `RESERVED` |
| 3. Проверить CSV | B сохраняет отчёт или причину ошибки и запись outbox | `JobCompleted` или `JobFailed` | B очищает данные отчёта и оставляет отметку `INVALIDATED`, в том числе для запоздалой задачи | В B `PREPARED` или `FAILED`, в API пока `RESERVED` |
| 4. Подготовить публикацию | A сохраняет закрытую копию отчёта и запись outbox | `ReportReady` | Очистить копию и время завершения | `PROCESSED`, результат ещё скрыт |
| 5. Опубликовать | A переносит единицу из `reserved` в `spent`, открывает отчёт и пишет outbox | `ReportPublished` | Отозвать доступ и вернуть списание в резерв, затем выполнить компенсации шагов 4–1 | `DONE`, отчёт доступен |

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

Каждая `TX` — локальная транзакция PostgreSQL. У сервисов отдельные схемы `api` и `worker` в одной базе. Релей публикует сообщения после коммита. Через `tasks` A передаёт задания в B, а из `results` получает ответы B и собственные события `JobCreated` и `ReportReady`.

**Отмена.** До резерва `DELETE` сразу переводит задачу в `CANCELLED`. После резерва A закрывает доступ к отчёту и переходит в `COMPENSATING`. Только после `ReportInvalidated` от B сервис A освобождает резерв. При ошибке итогом будет `FAILED` и `JobRejected`, при отмене — `CANCELLED` и `JobCancelled`.

### Transactional outbox

В ДЗ-10 двойная запись возникала в обоих сервисах.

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

Первичный ключ `processed` — `(consumer, event_id)`. В [dispatch](queue_interaction/broker.py) обработчик регистрирует доставку через `INSERT ... ON CONFLICT DO NOTHING`. Если ключ уже есть, обработчик пропускает повтор. Иначе он фиксирует запись и бизнес-изменения в одной транзакции. ACK уходит после коммита. При сбое до коммита RabbitMQ может доставить сообщение снова.

| Повтор | Бизнес-эффект |
|---|---|
| A получает `JobCompleted` дважды | Только из `RESERVED` можно перейти в `PROCESSED`. Появляется один `ReportReady`. Повтор не меняет отчёт и `completedAt` |
| A получает `JobFailed` дважды | Один переход из `RESERVED` в `COMPENSATING`. Повтор ошибки или `ReportInvalidated` не возвращает квоту второй раз |
| A получает запоздалый результат после отмены | Блокировка строки задачи и проверка статуса не дают вновь открыть отчёт. При конкуренции успеха и ошибки принимается первый допустимый переход |
| B получает повторную задачу | B отправляет `JobCompleted` и `JobFailed` в `results`. Сам B читает `tasks`. Повтор `QuotaReserved` отсекается по идентификатору события и первичному ключу `reports.job_id` |
| B получает отмену раньше задачи | UPSERT создаёт отметку `INVALIDATED`. Опоздавшая задача не перезапишет её. Повторная отмена не создаст второе подтверждение |
| Событие результата ошибочно попало в `tasks` | У B нет такого входного контракта. Сообщение отклоняется без повторной постановки |

Даже при новом `event_id` для того же шага действуют проверка статуса и уникальность `job_id`. Повторный HTTP POST создаёт новую задачу с новым UUID.

## Проверка трёх уровней

После запуска Compose выполните обе команды из корня проекта.

```bash
docker compose run --rm tests
docker compose run --rm tests python tests/smoke.py http://api:8000
```

1. **Идемпотентность.** Две доставки `JobCompleted` дают один отчёт и одно списание. При повторе `JobFailed` резерв освобождается один раз.
2. **Outbox.** Тест завершает процесс релея сразу после подтверждения RabbitMQ, до отметки `published_at`. После перезапуска релей повторяет отправку с тем же `message_id`. Сервис A создаёт один `ReportReady`.
3. **Kubernetes.** [Семь манифестов Kompose](k8s/generated/) получены из Compose ДЗ-10. [Инструкция для ДЗ-12](k8s/README.md) описывает правки портов Service, проб, `depends_on` и внешнего доступа. Развёртывание проверено в kind через `port-forward`.

[Восемь интеграционных тестов](tests/test_saga.py) используют временную БД и отдельную очередь RabbitMQ. [Три сквозных теста](tests/smoke.py) работают с запущенным API. На время теста оставьте одну проверку в запасе и не меняйте баланс. После тестов баланс восстанавливается, задачи остаются в истории.

<details>
<summary>Что проверяет каждый интеграционный тест</summary>

- `test_completed_twice_one_charge_and_revocation` проверяет повтор результата, неизменность времени, одно списание и отзыв.
- `test_failed_twice_one_refund` проверяет повтор ошибки и однократное освобождение резерва.
- `test_last_slot_is_reserved_once` запускает две конкурирующие заявки на последнее место.
- `test_early_cancellation_and_late_task` проверяет отмену до резервирования и запоздалую доставку в B.
- `test_cancel_before_publication_ignores_late_results` проверяет отмену после подготовки отчёта. Поздние события не открывают доступ и не списывают квоту.
- `test_invalid_deliveries_do_not_block_next_message` отправляет некорректные сообщения и проверяет, что оба сервиса обработают следующие за ними корректные сообщения.
- `test_rollback_includes_processed_and_outbox` прерывает обработку до COMMIT и проверяет откат всех трёх записей и успешный повтор.
- `test_relay_crash_after_publish_before_mark` проверяет повторную публикацию после сбоя, время отметки и однократное списание.

</details>

## Примеры запросов

`POST /jobs` возвращает `202 Accepted`, заголовок `Location: /jobs/{id}` и JSON с `id` и `status: ACCEPTED`. `GET /quota` показывает доступный остаток `available = capacity − reserved − spent`. По умолчанию общая квота составляет 100 проверок. `JOB_QUOTA` задаёт лимит при первом запуске с чистой БД.

<details>
<summary>curl · отправка, проверка и отзыв отчёта</summary>

```bash
curl -i -H "Content-Type: application/json" --data-binary @examples/job.json http://localhost:8000/jobs
curl http://localhost:8000/quota
```

Подставьте `id` из ответа вместо `JOB_ID`. Перед отзывом дождитесь `DONE`.

```bash
curl http://localhost:8000/jobs/JOB_ID
curl -X DELETE http://localhost:8000/jobs/JOB_ID
curl http://localhost:8000/jobs/JOB_ID
```

</details>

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

<details>
<summary>Успех, ошибки и отмена</summary>

| Что проверить | Как воспроизвести | Что увидит клиент |
|---|---|---|
| Успех | Отправить пример | `DONE`, `result`, `completedAt`. Одна единица переходит из `reserved` в `spent` |
| Ошибка до старта саги | Передать `{"csv":"a,a"}` | `422`, задача не создаётся |
| Ошибка после резерва | Передать `{"csv":"a,b"}`, только заголовок | `202`, затем `FAILED` с причиной `CSV has no data rows`. Резерв освобождён |
| Отмена или отзыв | Вызвать `DELETE /jobs/{id}` во время обработки или после `DONE` | `202`, доступ закрыт сразу. После компенсации `CANCELLED`, квота восстановлена |
| Нет свободных проверок | Задать `JOB_QUOTA=0` при первом запуске с чистой БД | `FAILED` с причиной `Quota exhausted`. Задача в B не отправляется |

</details>

<details>
<summary>Проверка при остановке RabbitMQ и перезапуске сервисов</summary>

Для проверки недоступности брокера после старта выполните `docker compose stop rabbitmq`, отправьте пример и проверьте `ACCEPTED`. Следующий запрос покажет `JobCreated` без отметки публикации.

```bash
docker compose exec postgres psql -U queue_demo jobs -c "SELECT job_id, event_type, published_at FROM api.outbox WHERE published_at IS NULL"
docker compose start rabbitmq
```

После восстановления брокера тот же UUID дойдёт до `DONE`. Командой `docker compose restart api worker` можно проверить сохранность отчёта после перезапуска обоих приложений.

</details>

В [RabbitMQ Management](http://localhost:15672/#/queues) логин и пароль `queue_demo`. Для остановки с сохранением данных выполните `docker compose down`.

## Ограничения демонстрации

Проект рассчитан на локальный запуск без аутентификации. При недоступности B компенсация ждёт его ответа без тайм-аута. Очереди для отклонённых сообщений нет. Исходный CSV остаётся в outbox даже после отзыва отчёта, поэтому используйте учебные данные.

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

Запрос на сокращение README после оценки готовности к сдаче

> Давай тогда поправим то что ты считаешь необходимым минимальными доработками.

</details>
