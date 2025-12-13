
# PlaceholderDB

Плагин для **Purpur/Paper 1.21.7** (API `1.21.7-R0.1-SNAPSHOT`) с интеграцией **PlaceholderAPI** и **MariaDB**:

- опционально **пишет значения плейсхолдеров в MariaDB** (EAV: `playername + placeholder -> value`)
- поднимает **локальное HTTP API** (REST), которое **парсит любые плейсхолдеры “на лету” через PlaceholderAPI** и отдаёт результат бэкенду

> Рекомендуемый сценарий: бэкенд и сервер Minecraft на одной машине, REST слушает `127.0.0.1`.

---

## Возможности

### REST (live parsing)
- `GET /player/placeholder` → возвращает значение плейсхолдера для игрока
- `GET /parse?player=...&placeholder=...` → то же самое через query
- Placeholder можно передавать **без `%`** (`vault_eco_balance`), плагин сам обернёт в `%...%`
- Опциональная защита токеном (`X-API-Key` или `token=`)

### MariaDB (опционально)
- 2 подключения:
  - `database.read` — откуда читать список игроков (таблица с `playername`)
  - `database.write` — куда писать значения (`PlaceholderDB` по умолчанию)
- `UPSERT` без лишних обновлений: если `value` не изменился — строка не переписывается

---

## Требования

- Java **21**
- Сервер **Purpur/Paper 1.21.7**
- Плагин **PlaceholderAPI**
- MariaDB

---

## Установка

1. Скопируй `PlaceholderDB-1.0.0.jar` в папку сервера:
```

plugins/

```
2. Убедись, что `PlaceholderAPI.jar` тоже лежит в `plugins/`.
3. Запусти сервер.
4. Настрой конфиг:
```

plugins/PlaceholderDB/config.yml

```
5. Перезапусти сервер или выполни:
```

/phdb reload

````

---

## Конфигурация (`config.yml`)

### Базы данных

- `database.write` — БД для хранения `PlaceholdersB`
- `database.read` — БД с таблицей пользователей (колонка `playername`)

### Таблица для EAV
По умолчанию плагин создаёт таблицу (если включено `createTargetTableIfMissing: true`):

- `playername VARCHAR(120)`
- `placeholder VARCHAR(255)`
- `value TEXT`
- `PRIMARY KEY (playername, placeholder)`

### Poll (опционально)
Если тебе не нужен периодический сбор в БД (например ты пользуешься только REST), выключи:
```yml
poll:
enabled: false
````

### REST (рекомендуемая локальная настройка)

```yml
rest:
  enabled: true
  bind: "127.0.0.1"
  port: 8080
  token: ""
  format: "json"
  timeoutMillis: 2000
  writeToDb: false
```

---

## REST API

### 1) Path-формат

```
GET http://127.0.0.1:8080/<player>/<placeholder>
```

Пример:

```
GET http://127.0.0.1:8080/Notch/vault_eco_balance
```

Плагин превратит `vault_eco_balance` в `%vault_eco_balance%`.

### 2) Query-формат

```
GET http://127.0.0.1:8080/parse?player=<player>&placeholder=<placeholder>
```

Пример:

```
GET http://127.0.0.1:8080/parse?player=Notch&placeholder=vault_eco_balance
```

### Ответы

#### JSON (rest.format: "json")

Успех:

```json
{
  "ok": true,
  "player": "Notch",
  "placeholder": "%vault_eco_balance%",
  "value": "123.45"
}
```

Таймаут (например сервер занят):

* HTTP `504`

Ошибка:

* HTTP `500`

#### Text (rest.format: "text")

Тело ответа — просто строка `value`.

### Авторизация токеном

В конфиге:

```yml
rest:
  token: "MY_SECRET"
```

Вызов через header:

```bash
curl -H "X-API-Key: MY_SECRET" "http://127.0.0.1:8080/Notch/vault_eco_balance"
```

Или через query:

```bash
curl "http://127.0.0.1:8080/parse?player=Notch&placeholder=vault_eco_balance&token=MY_SECRET"
```

---

## Команды

* `/phdb reload` — перечитать конфиг и перезапустить REST (если включен)
* `/phdb poll <nick>` — опросить список плейсхолдеров из `placeholders:` и записать в БД
* `/phdb pollall` — опросить всех (из `players.mode`) и записать в БД

Права:

* `placeholderdb.admin` (по умолчанию `op`)

---

## Сборка

Требуется установленный Java 21.

```bash
apt update -y
apt install -y git unzip zip nano gradle
```

В проекте:

```bash
gradle wrapper --gradle-version 9.2.1
chmod +x gradlew
./gradlew clean build
```

Готовый jar:

```
build/libs/PlaceholderDB-1.0.0.jar
```

---

## Загрузка на удалённый сервер (SCP)

```bash
apt install -y openssh
scp build/libs/PlaceholderDB-1.0.0.jar USER@HOST:/path/to/server/plugins/
```

---

## Примечания по производительности

* REST live-парсинг вызывает PlaceholderAPI на **main-thread**, поэтому не делай слишком частые запросы.
* Некоторые плейсхолдеры требуют онлайн-игрока и могут возвращать пусто/сам плейсхолдер для offline.
