# jarvis-mxboard-poller

Локальный PULL-мост **mxBoard → Jarvis**: дёргает агента-исполнителя/менеджера в
Telegram-топике по событиям доски, БЕЗ выставления Jarvis наружу.

## Зачем pull, а не push

Сайт mxBoard — на внешнем хостинге; Jarvis — на этой машине за NAT, HTTP-API для
запуска агента у него нет (enqueue = прямой INSERT в его SQLite `jobs`). Push потребовал
бы тоннель + открытый наружу триггер запуска LLM-агентов. Поллер живёт рядом с Jarvis:
ходит на **публичный** REST mxBoard, читает журнал по курсору и пишет job прямо в
локальную БД Jarvis. Ни входящего порта, ни тоннеля.

## Как работает

```
mxBoard REST /events?since=<cursor>   →   poller   →   INSERT jobs(status='pending')
   (Bearer = токен менеджера)            (маршрут)       (bot_state.db Jarvis)
                                                              ↓
                                                     watcher Jarvis → агент в топике
```

Маршрутизация (в `config.toml`, не хардкод):

| Событие | Роль (кого дёрнуть) |
|---|---|
| создана задача | исполнитель |
| стадия → `plan` | менеджер (одобрить/скорректировать план) |
| стадия → `confirm` | исполнитель (реализовать план) |
| стадия → `review` | менеджер (код-ревью; вернуть в `in_progress` при правках) |
| стадия → `in_progress` | исполнитель (возврат в работу) |
| новый комментарий | участник, который его НЕ писал |

Роль → топик берётся из привязки проекта. Выбрана модель **один топик на проект**
(`thread = N`): обе роли идут в один топик, различаясь текстом. Возможна и модель двух
топиков (`executor_thread` / `manager_thread`).

## Установка

```bash
cp config.toml.example config.toml
# заполнить: rest_token (менеджерский, из apps/mxboard/config/mxboard-agents.json),
# projects.<key>.thread (thread_id топика проекта). default_chat_id уже проставлен.
```

Зависимостей нет — только stdlib Python ≥ 3.11 (`tomllib`, `sqlite3`, `urllib`).

## Запуск

```bash
python3 poller.py --once      # один проход (для проверки/cron)
python3 poller.py             # демон (poll_interval сек)
```

`dry_run = true` в конфиге — только логировать, что бы отправили, без записи в `jobs`.
Обкатывать сначала так.

### systemd (user-служба)

```bash
mkdir -p ~/.config/systemd/user
cp jarvis-mxboard-poller.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now jarvis-mxboard-poller
journalctl --user -u jarvis-mxboard-poller -f
```

## Курсор

`state_file` хранит id последнего обработанного события журнала; продвигается после
каждого события. Сбросить (перечитать всё заново) — удалить файл. Начать «с текущего
момента» — записать в него текущий max id из `/events?since=0` (последний `cursor`).
