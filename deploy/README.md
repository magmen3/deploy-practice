# Кластер на 2-3 ВМ

Всё ставится как обычные systemd-сервисы, реплики это дочерние процессы агента. Контейнеров нет.

## Кто где живёт

| Хост | Роль | Адрес | Порты |
| --- | --- | --- | --- |
| ctrl | контроллер | 10.0.0.10 | 7600/tcp, единственный публичный |
| node-1 | агент | 10.0.0.11 | 7611/tcp, только с IP контроллера |
| node-2 | агент | 10.0.0.12 | 7612/tcp, только с IP контроллера |

Реплики payload слушают 127.0.0.1:71xx на своей ноде.

## Подготовка ВМ

Ubuntu 22.04, 24.04 или Debian 12. Нужен Node.js 18.17 или новее:

```bash
sudo apt update && sudo apt install -y rsync curl
curl -fsSL https://deb.nodesource.com/setup_20.x | sudo -E bash -
sudo apt install -y nodejs
```

Клонируем репозиторий на каждую машину:

```bash
git clone https://github.com/magmen3/deploy-practice.git && cd deploy-practice
```

## Контроллер

```bash
sudo ./deploy/install.sh controller
sudo nano /etc/lxp/controller.env
sudo systemctl restart lxp-controller
curl -s http://127.0.0.1:7600/status
```

В `controller.env` надо поправить NODES, SERVICE_CONFIG и DEFAULT_REPLICAS. Пример лежит в [env/controller.env.example](env/controller.env.example). Новые ноды могут зарегистрироваться сами, тогда NODES можно оставить только со стартовыми.

## Агенты

На node-1:

```bash
sudo ./deploy/install.sh agent
sudo nano /etc/lxp/agent.env
```

Внутри должно быть примерно так:

```bash
PORT=7611
NODE_ID=node-1
AGENT_PUBLIC_URL=http://10.0.0.11:7611
CONTROLLER_URL=http://10.0.0.10:7600
PORT_RANGE=7100-7129
```

На node-2 меняем NODE_ID на node-2, PORT на 7612, AGENT_PUBLIC_URL на http://10.0.0.12:7612, PORT_RANGE на 7130-7159. Потом:

```bash
sudo systemctl restart lxp-agent
```

Агент сам зарегистрируется и начнёт присылать heartbeat. Проверка:

```bash
curl -s http://10.0.0.10:7600/status | jq '.nodes, .summary'
```

## Firewall

На контроллере открываем только его порт:

```bash
sudo ufw allow 7600/tcp
sudo ufw enable
```

На агентах пускаем контроллер и больше никого:

```bash
sudo ufw allow from 10.0.0.10 to any port 7611 proto tcp
sudo ufw enable
```

Порты 71xx открывать не надо, они слушают loopback. SSH настройте до включения ufw, иначе можно потерять доступ.

Если между ВМ есть приватная сеть, проще ограничить агентов её подсетью.

## Конфиг payload в S3

Задание разрешает держать конфиги в S3-совместимом хранилище, доступном только контроллеру.

1. Создайте бакет, например lxp-configs, и загрузите туда `configs/payload-service.json`
2. Сделайте объект публичным на чтение или сгенерируйте presigned URL с большим сроком
3. На контроллере укажите ссылку:

```bash
SERVICE_CONFIG=https://minio.example.com/lxp-configs/payload-service.json
```

4. Перезапустите `lxp-controller`. Агенты этот адрес не знают, конфиг приходит им в теле запроса на запуск.

Проверить, что контроллер видит конфиг:

```bash
curl -s http://10.0.0.10:7600/config | jq
```

## Проверка сценариев

```bash
CTRL=http://10.0.0.10:7600

# что было на старте
curl -s $CTRL/status | jq '.desiredReplicas, .summary'

# scale up и scale down
curl -s -X POST $CTRL/deploy -H 'content-type: application/json' -d '{"replicas":4}' | jq '.summary'
curl -s -X POST $CTRL/deploy -H 'content-type: application/json' -d '{"replicas":2}' | jq '.summary'

# запрос к приложению через прокси
curl -s "$CTRL/work?ms=50"

# автоскейлинг
curl -s -X POST $CTRL/autoscaling -H 'content-type: application/json' -d '{"enabled":true}'
for i in $(seq 1 8); do curl -s "$CTRL/work?ms=100" >/dev/null & done; wait
curl -s $CTRL/status | jq '.desiredReplicas, .replicas'
```

Падение ноды проверяется выключением ВМ или `sudo systemctl stop lxp-agent`. В /status нода станет offline, реплики поднимутся на оставшихся нодах.

## Обновление

```bash
git pull
sudo ./deploy/install.sh controller
```

На агентах то же самое, только `agent`. Скрипт копирует проект в /opt/lxp и перезапускает юнит. После рестарта контроллер заново находит живые реплики на агентах.
