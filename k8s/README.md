# Перенос Compose в Kubernetes

## Что сгенерировал Kompose

Исходник — [docker-compose.yml из ДЗ-10](https://github.com/luvairo-m/QueueInteraction/blob/a10ef9c2ef5fa71af340c7dead28608ad024e43b/docker-compose.yml).
Конвертация выполнена до изменения Compose в ветке `lecture-12`. Для воспроизведения запустите в каталоге исходной версии с пустым `k8s/generated`

```bash
kompose convert -f docker-compose.yml -o k8s/generated/
```

В [generated](generated/) лежат семь файлов Kompose 1.37.0. В аннотациях `kompose.cmd` абсолютный путь к локальному exe заменён на `kompose`. На Windows Kompose предупредил о проверке путей томов и отсутствии порта worker. Оба PVC и Deployment worker созданы. Подключать следует каталог `k8s` целиком через `-k`.

| Объект | Результат конвертации ДЗ-10 | Ручные изменения в [Kustomize](kustomization.yaml) |
|---|---|---|
| API | Deployment, Service 8000, переменные RabbitMQ, healthcheck как exec-liveness | Образ сборочной цели `api` с тегом `lecture-12`, адрес БД, TCP liveness и HTTP readiness на `/health`. При недоступном брокере API может записать задачу в БД |
| Worker | Deployment без Service, PVC, переменная демонстрации паузы | Нет входящих HTTP-запросов, поэтому Service не нужен. Убраны пауза перед ACK и файловый том. Добавлены образ `worker`, адрес БД и readiness с подключением к PostgreSQL и AMQP |
| RabbitMQ | Deployment с hostname, Recreate, PVC 100 Mi, liveness, Service только 15672 | В Service и контейнер добавлен 5672 для AMQP. 15672 оставлен для панели. Добавлены TCP startup/readiness, увеличены интервал liveness и размер PVC до 1 Gi |
| PostgreSQL | В ДЗ-10 отсутствовал | Добавлены [Deployment, Service 5432, PVC](postgres.yaml), readiness и Recreate |
| Порядок запуска | `depends_on: service_healthy` не перенесён | Init-контейнер обоих приложений ждёт `pg_isready`. При недоступности RabbitMQ обработчик и релей переподключаются. Readiness сама по себе порядок запуска не задаёт |
| Вход извне | ClusterIP внутри кластера, привязка Compose к localhost не перенесена | Для локальной проверки используем `kubectl port-forward`. Ingress, NodePort и публичный доступ к брокеру не нужны |

## Запуск в отдельном локальном кластере

Понадобятся Docker, kind и kubectl, а также свободное имя кластера `qi-lecture12`. Команды выполняются из корня репозитория. Пример для Linux-контейнеров amd64, проверенный с kind 0.30.0 и Kubernetes 1.34.0. На другой архитектуре выберите соответствующую платформу. В существующем кластере нужны доступные образы и стандартный StorageClass для PVC.

```bash
docker compose build api worker
docker compose pull postgres rabbitmq
kind create cluster --name qi-lecture12 --wait 120s
docker image save --platform linux/amd64 -o qi12-images.tar queueinteraction-api:lecture-12 queueinteraction-worker:lecture-12 postgres:16-alpine rabbitmq:4.4.1-management
kind load image-archive --name qi-lecture12 qi12-images.tar
kubectl --context kind-qi-lecture12 apply --dry-run=server -k k8s
kubectl --context kind-qi-lecture12 apply -k k8s
kubectl --context kind-qi-lecture12 wait --for=condition=available --timeout=150s deployment --all
kubectl --context kind-qi-lecture12 get pods,svc,pvc
kubectl --context kind-qi-lecture12 port-forward service/api 18012:8000
```

Сохранение образов с одной платформой устранило ошибку `content digest … not found` при прямой загрузке из Docker Desktop в kind. После импорта временный архив можно удалить.

Откройте [CSV Lab](http://localhost:18012/) или из другого терминала выполните `python tests/smoke.py http://localhost:18012`. Для панели RabbitMQ при свободном порте 15672 запустите `kubectl --context kind-qi-lecture12 port-forward service/rabbitmq 15672:15672`. Порт может быть занят Compose.

Проверка в новом namespace дала четыре готовых Pod без рестартов. Через Service API прошли успешная публикация, ошибка проверки CSV и отмена до и после публикации.

Остановите перенаправление портов сочетанием Ctrl+C. Для удаления только этого тестового кластера вместе с его данными выполните `kind delete cluster --name qi-lecture12`. Манифесты предназначены для локального занятия. Учебные пароли видны в YAML, база и брокер работают в одной реплике.
