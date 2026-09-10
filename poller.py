#!/usr/bin/env python3
"""
jarvis-mxboard-poller — локальный PULL-мост «mxBoard → Jarvis».

Зачем именно pull. Сайт mxBoard живёт на внешнем хостинге, Jarvis — на локальной
машине за NAT. Прямой push (плагин MODX → Jarvis) потребовал бы выставить Jarvis наружу
(тоннель + открытый триггер запуска агентов). Вместо этого поллер, запущенный рядом с
Jarvis, сам ходит на ПУБЛИЧНЫЙ REST mxBoard, читает ленту журнала по курсору и пишет
non-job trigger в локальную SQLite Jarvis — без всякой экспозиции Jarvis наружу.

Что делает. Раз в poll_interval секунд:
  GET <rest_url>?path=events&since=<cursor>  (Bearer = токен менеджера) →
  каждое событие (создание / смена стадии / комментарий) по правилам маршрутизации →
  текст-триггер → INSERT в agent_triggers(status='pending') нужного топика Telegram.
Poller НЕ создаёт Jarvis job: job-обёртка сама шлёт служебные safety-нотисы Менеджеру
при ответе или interrupt, а для mxBoard-задач источник истины — комментарии карточки.

Маршрутизация — по типу события и АВТОРУ действия, а не по названию стадии.
Названия промежуточных стадий (`plan`, `confirm`, `review`, …) для поллера не
участвуют в маршрутизации: кто должен сделать следующий ход, определяется тем, кто
сделал предыдущий. При этом описание целевой стадии (`description`) считается prompt'ом
для адресата trigger'а и подмешивается в текст запуска:
  - create                    → никого (постановка вызревает в начальной стадии)
  - move / comment от автора   → будим исполнителя (assignee)
  - move / comment от исполнителя → будим Менеджера (автора задачи)
  - move / comment от третьего лица → будим исполнителя (сторонний ход — вводная в работу)
Начальная и финальная стадии молчат. Их ключи поллер не знает наизусть, а берёт из
данных доски: `GET /projects/{id}/columns` отдаёт колонки с флагами `is_initial` /
`is_final` (у mxBoard ровно один носитель каждого флага на проект). Так проект со
своим набором колонок маршрутизируется правильно без правки кода и конфига.
Конфиг (`start_stage` / `final_stage`) — только страховка, если доска флаги не
проставила; нет ни того ни другого — НЕ гейтим и пишем в лог: молчащий поллер хуже
лишнего trigger, потому что пропущенный запуск не виден никому.

Привязка проекта к топику живёт В САМОМ mxBoard, не в конфиге: описание проекта
(`description`) имеет вид `<путь к репозиторию>|<thread_id>`, например
`/home/user/projects/myproject|4242`. Путь нужен исполнителю (по нему он
понимает, где лежит код), число после `|` — нам. Поллер лениво строит карту
`project.key -> {thread, стадии}` из GET /projects (+ /columns) и обновляет её, когда
встречает незнакомый ключ или когда карта протухла. Поэтому новый проект,
исправленное описание и перенос флага стадии подхватываются БЕЗ рестарта службы.
	Trigger Тимлиду уходит в `teamlead_thread` (fallback: `manager_thread`),
	trigger исполнителю — в топик проекта.

Временный топик задачи. Один постоянный топик на проект плохо держит параллельную
работу: пока в нём идёт объёмная фича, срочный багфикс ждать не должен. Поэтому у
задачи есть необязательное поле `execution_thread` — если оно заполнено валидным
thread_id, trigger уходит туда вместо дефолтного топика проекта. Значение читается из
GET /tasks/{num} (событие журнала полей задачи не несёт). Приоритет:
    task.execution_thread → project.description → алерт Менеджеру
Пустое поле — штатный fallback на дефолт проекта; заполненное мусором НЕ падает в
дефолт молча, а даёт алерт: карточка явно просилась в другой топик.
Override действует ТОЛЬКО на trigger исполнителю: временный топик заводится под работу
по задаче, и загонять туда Менеджера значит уводить его из его рабочего топика.

Флаг «не трогать». Часть задач оператор ведёт сам, без агентов. Поле задачи
`poller_ignore` («Да» / «Нет», по умолчанию пусто) выключает поллер на карточке
целиком: ни trigger исполнителю, ни trigger Менеджеру, ни алерт о непривязанном
проекте. Игнор включается ТОЛЬКО явным «Да»: пустое, «Нет» и любое непонятное
значение — работаем как обычно. Fail-open здесь принципиален — лишний trigger
оператор увидит и погасит, а молча пропавший запуск не увидит никто.

Если привязки нет ни в карте, ни после обновления — событие не теряется молча:
	поллер пишет trigger в топик Тимлида с ev_id/project_key/num/action, чтобы можно
было заполнить описание и при необходимости переиграть событие вручную.

Идемпотентность: курсор (id последнего обработанного события журнала) хранится в
state_file и продвигается после каждого события. Один и тот же лог не порождает двух
триггеров (кроме краша ровно между INSERT и записью курсора — тогда одно повторное).
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

EXECUTOR_REPORT_INSTRUCTION = (
    "\n\nПосле завершения текущего хода напиши комментарий в этой задаче mxBoard "
    "с результатом: что сделано, что проверено и какие ограничения остались."
)

# Смена стадии приходит двумя разными action: обычный переход — `move`, перевод в
# финальную колонку — `close` (mxBoard называет его отдельно). Везде, где важен сам
# факт смены стадии, сравнивать надо с этим набором, а не с одним `move`: 05.09.2026
# по карточке 2609-41 закрытие пришло как `close`, is_task_closed() его не узнал и
# сеансы участников остались незакрытыми.
MOVE_ACTIONS = ("move", "close")
# События, которые вообще участвуют в схлопывании и адресации.
HANDOFF_ACTIONS = MOVE_ACTIONS + ("comment",)

DEFAULT_COMMENT_DEBOUNCE_SECONDS = 20
DEFAULT_COMMENT_MOVE_COALESCE_SECONDS = 120
# Комментарий без упоминания никого не будит (см. targets_for_event). Чтобы задача
# не зависла молча, такой комментарий кладётся в pending и через это окно всё-таки
# доставляется по общему правилу «будим второго участника». 0 — watchdog выключен.
DEFAULT_COMMENT_WATCHDOG_SECONDS = 1800
# Закрытие карточки: mxBoard сам двигает следующую задачу очереди (QueueService,
# channel='queue'), и её побудка прилетает в ту же секунду, что и `close`. Если
# отдать её сразу, она попадёт в сеанс, который мы прямо сейчас закрываем, — и
# новая задача начнётся в контексте предыдущей. Придерживаем автозапуск на это
# окно: закрытие сеансов идёт через bot_state.db, воркер бота опрашивает его
# раз в 2 с, одного такта поллера хватает с запасом.
DEFAULT_QUEUE_START_DELAY_SECONDS = 20
# Потолок этой придержки. Основной критерий — факт закрытия сеанса, но заявка на
# закрытие снимается по close_wait_seconds, а сеанс могли открыть заново руками:
# без потолка карточка очереди зависла бы навсегда. Истёк — отдаём побудку и
# пишем об этом в лог.
DEFAULT_QUEUE_START_MAX_WAIT_SECONDS = 300
# Сколько ждать освобождения топика, прежде чем закрыть сеанс принудительно.
# Топик занят — по нему идёт ход агента; убивать его посреди работы нельзя.
DEFAULT_CLOSE_WAIT_SECONDS = 1800
START_ACK_RE = re.compile(r"^начал[а]? выполнение[.!]?$", re.IGNORECASE)
# Логин MODX: буквы, цифры и `._-`. Собаку перед ним требуем, точку после — нет
# (`@ai-agent,` и `@ai-agent.` — то же упоминание, хвост в логин не втягиваем).
MENTION_RE = re.compile(r"@([A-Za-z0-9](?:[A-Za-z0-9._-]{0,62}[A-Za-z0-9])?)")


def config_candidates() -> list:
    """
    Порядок поиска конфига. `--config PATH` — первым, чтобы изолированный прогон
    (смоук на копии с dry_run) не мог молча взять боевой config.toml: ровно это
    однажды и случилось — «сухой» тест создал реальный запуск.
    """
    explicit = None
    argv = sys.argv[1:]
    for i, arg in enumerate(argv):
        if arg == "--config" and i + 1 < len(argv):
            explicit = argv[i + 1]
        elif arg.startswith("--config="):
            explicit = arg.split("=", 1)[1]
    return [
        explicit,
        os.environ.get("POLLER_CONFIG"),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.toml"),
        os.path.expanduser("~/.config/jarvis-mxboard-poller/config.toml"),
    ]

# Две роли-адресата. Различаются не только текстом-триггером, но и топиком:
# исполнитель работает в топике проекта (или во временном топике задачи), Менеджер —
# всегда в своём. Никакой таблицы «стадия → роль» больше нет: роль выводится из того,
# кто сделал предыдущий ход (см. targets_for_event).
ROLE_EXECUTOR = "executor"
ROLE_MANAGER = "manager"


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def load_config() -> dict:
    for path in config_candidates():
        if path and os.path.isfile(path):
            with open(path, "rb") as fh:
                cfg = tomllib.load(fh)
            cfg["_path"] = path
            return cfg
    sys.exit(
        "Нет config.toml. Скопируйте config.toml.example → config.toml и заполните "
        "(rest_url, rest_token, jarvis_db, projects.*)."
    )


def state_path(cfg: dict) -> str:
    raw = cfg.get("state_file") or "~/.local/state/jarvis-mxboard-poller/cursor"
    return os.path.expanduser(raw)


def read_cursor(cfg: dict) -> int:
    p = state_path(cfg)
    try:
        with open(p, "r", encoding="utf-8") as fh:
            return int((fh.read() or "0").strip() or 0)
    except (FileNotFoundError, ValueError):
        return 0


def write_cursor(cfg: dict, cursor: int) -> None:
    p = state_path(cfg)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(str(int(cursor)))
    os.replace(tmp, p)


def pending_path(cfg: dict) -> str:
    """Отложенные комментарии без упоминания — рядом с курсором, тем же state_file."""
    return state_path(cfg) + ".pending.json"


def close_pending_path(cfg: dict) -> str:
    """Запрошенные закрытия сеансов, ждущие освобождения топика."""
    return state_path(cfg) + ".closes.json"


def _read_json_list(path: str) -> list[dict]:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (FileNotFoundError, ValueError):
        return []
    return data if isinstance(data, list) else []


def _write_json_list(path: str, items: list[dict]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(items, fh, ensure_ascii=False)
    os.replace(tmp, path)


def read_pending(cfg: dict) -> list[dict]:
    return _read_json_list(pending_path(cfg))


def write_pending(cfg: dict, items: list[dict]) -> None:
    _write_json_list(pending_path(cfg), items)


def read_close_pending(cfg: dict) -> list[dict]:
    return _read_json_list(close_pending_path(cfg))


def write_close_pending(cfg: dict, items: list[dict]) -> None:
    _write_json_list(close_pending_path(cfg), items)


def rest_get(cfg: dict, path: str, **params) -> dict:
    """GET к REST mxBoard. Возвращает data; бросает при HTTP/логической ошибке."""
    # ?path= — фолбэк-маршрутизация rest.php: не зависит от того, отдаёт ли сервер
    # PATH_INFO, а это настройка, которой на shared-хостинге обычно не управляют.
    url = cfg["rest_url"] + "?" + urllib.parse.urlencode({"path": path, **params})
    req = urllib.request.Request(url, headers={
        "Authorization": "Bearer " + cfg["rest_token"],
        "Accept": "application/json",
    })
    with urllib.request.urlopen(req, timeout=int(cfg.get("http_timeout", 20))) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    if not body.get("success"):
        raise RuntimeError(f"REST {path} error: " + str(body.get("message")))
    return body.get("data")


def fetch_events(cfg: dict, since: int) -> dict:
    data = rest_get(cfg, "events", since=since, limit=int(cfg.get("batch_limit", 100)))
    return data or {"events": [], "cursor": since}


# ── Карта project.key → {thread, стадии} ────────────────────────────────────────
# Источник истины — сам mxBoard: топик в описании проекта, ключи начальной и финальной
# стадии во флагах его колонок. Живёт в памяти процесса и обновляется лениво: только
# когда встретился незнакомый ключ (и не чаще projects_refresh_min_interval) либо когда
# карта протухла. Никакого [projects.*] и [rules] в конфиге больше нет.

_project_meta: dict[str, dict] = {}
# None = карту не строили ни разу. Именно None, а НЕ 0.0: возраст считается от
# time.monotonic(), а это время с загрузки машины, не epoch. С нулём «ни разу не
# обновляли» и «обновили в момент загрузки» — одно и то же значение, и на свежей
# машине предохранитель projects_refresh_min_interval глушил первое же построение
# карты: событие в первые 60 секунд после boot уходило ложным алертом «нет
# привязки проекта» вместо запуска исполнителя. Поймано CI 2026-07-25 (на машине
# разработчика невидимо — uptime там всегда больше минуты).
_last_refresh: float | None = None


def parse_thread(description: str) -> int:
    """
    Описание проекта = `<путь к репозиторию>|<thread_id>`, например
    `/home/user/projects/myproject|4242`. Путь нужен исполнителю (без него
    работать негде), номер топика — нам.

    Разделитель `|`, а не `:`: двоеточие уже встречается внутри значений
    (`git@github.com:ShevArtV/mxboard.git`), и парсинг стал бы неоднозначным.

    Нет `|`, пусто, не число → 0 (привязки нет → эскалация Менеджеру).
    """
    tail = (description or "").rsplit("|", 1)[-1].strip()
    # Только положительное целое: thread_id в Telegram всегда > 0, а отрицательное
    # почти наверняка вписанный по ошибке chat_id — такому лучше уйти в алерт.
    if "|" not in (description or "") or not re.fullmatch(r"\d+", tail):
        return 0
    return int(tail) if int(tail) > 0 else 0


def parse_stage_flags(columns) -> tuple[str, str]:
    """
    Колонки проекта → (ключ начальной стадии, ключ финальной стадии).

    Флаги `is_initial` / `is_final` — собственная семантика mxBoard: у проекта ровно
    один носитель каждого (StructureService переносит флаг при назначении и не даёт
    удалить носителя). Поэтому поллеру не нужно знать, что стадии зовут `backlog` и
    `done`: доска сама говорит, какая из её колонок стартовая, а какая финальная.

    Флага нет ни на одной колонке → пустая строка: решение о fallback — уровнем выше.
    """
    start = final = ""
    for col in columns or []:
        key = str(col.get("key") or "")
        if not key:
            continue
        if col.get("is_initial") and not start:
            start = key
        if col.get("is_final") and not final:
            final = key
    return start, final


def parse_stage_descriptions(columns) -> dict[str, str]:
    """Колонки проекта → {stage_key: description} без пустых описаний."""
    out: dict[str, str] = {}
    for col in columns or []:
        key = str(col.get("key") or "")
        description = str(col.get("description") or "").strip()
        if key and description:
            out[key] = description
    return out


def project_stage_data(cfg: dict, project_id: int, project_key: str) -> tuple[str, str, dict[str, str]]:
    """
    Метаданные стадий проекта. Основной источник — доска (GET /projects/{id}/columns),
    конфиг — только страховка для стартовой/финальной стадии.

    Не смогли определить ни там, ни там → ('', '') и запись в лог. Гейта не будет:
    лишний trigger виден, а пропущенный запуск не виден никому —
    та же логика, что для события без task_stage.
    """
    start = final = ""
    descriptions: dict[str, str] = {}
    if project_id:
        try:
            columns = rest_get(cfg, f"projects/{project_id}/columns")
            start, final = parse_stage_flags(columns)
            descriptions = parse_stage_descriptions(columns)
        except Exception as exc:  # noqa: BLE001 — сеть/права: падаем на конфиг
            log(f"проект «{project_key}»: не удалось прочитать колонки: {exc}")

    start = start or str(cfg.get("start_stage") or "").strip()
    final = final or str(cfg.get("final_stage") or "").strip()
    if not start and not final:
        log(f"проект «{project_key}»: ни доска, ни конфиг не задают начальную/финальную "
            f"стадию — гейт стадий отключён, будят все события")
    return start, final, descriptions


def project_stages(cfg: dict, project_id: int, project_key: str) -> tuple[str, str]:
    """Backward-compatible helper for tests and callers that need only silent gates."""
    start, final, _descriptions = project_stage_data(cfg, project_id, project_key)
    return start, final


def refresh_projects(cfg: dict) -> None:
    """Перечитать /projects (+ колонки) в карту. Бросает наверх — решает вызывающий."""
    global _last_refresh
    _last_refresh = time.monotonic()
    fresh: dict[str, dict] = {}
    for p in rest_get(cfg, "projects") or []:
        thread = parse_thread(str(p.get("description") or ""))
        if not thread:
            continue
        key = str(p.get("key") or "")
        project_id = int(p.get("id") or 0)
        start, final, descriptions = project_stage_data(cfg, project_id, key)
        fresh[key] = {"thread": thread, "project_id": project_id,
                      "start_stage": start, "final_stage": final,
                      "stage_descriptions": descriptions}
    _project_meta.clear()
    _project_meta.update(fresh)
    log("карта проектов обновлена: " + (", ".join(
        f"{k}→{m['thread']} [{m['start_stage'] or '?'}…{m['final_stage'] or '?'}]"
        for k, m in sorted(fresh.items())) or "—"))


def resolve_project(cfg: dict, project_key: str) -> tuple[dict, str]:
    """
    Данные проекта для маршрутизации. Возврат (meta, reason): reason '' — нашли,
    'unmapped' — привязки нет, 'rest_error' — /projects недоступен (НЕ вина проекта,
    поэтому Менеджера таким не будим).
    """
    age = float("inf") if _last_refresh is None else time.monotonic() - _last_refresh
    meta = _project_meta.get(project_key)
    # Карта свежая и ключ найден — ничего не делаем. TTL нужен для случая «топик или
    # флаг стадии у уже привязанного проекта ПОМЕНЯЛИ»: промаха не будет, и без
    # протухания карта держала бы старые значения до рестарта службы.
    if meta and age < int(cfg.get("projects_ttl", 300)):
        return meta, ""

    if not meta and age < int(cfg.get("projects_refresh_min_interval", 60)):
        return {}, "unmapped"

    try:
        refresh_projects(cfg)
    except Exception as exc:  # noqa: BLE001 — сеть/токен: карта в памяти продолжает работать
        log(f"не удалось обновить карту проектов: {exc}")
        # Протухшая, но валидная привязка лучше пропущенного события.
        return (meta, "") if meta else ({}, "rest_error")

    meta = _project_meta.get(project_key)
    return (meta, "") if meta else ({}, "unmapped")


# ── Поля задачи: временный топик и флаг «не трогать» ────────────────────────────
# Дефолт проекта плохо держит параллельные задачи: если в основном топике идёт
# объёмная фича, срочный багфикс должен стартовать немедленно, а не ждать агента.
# Поэтому у задачи есть необязательное поле `execution_thread` — временный топик,
# который Менеджер создаёт вручную и вписывает в карточку.
#
# Второе поле, `poller_ignore`, выключает поллер на конкретной задаче: часть задач
# оператор ведёт сам, без агентов, и будить по ним никого не надо.
#
# Читаем их из GET /tasks/{num}: событие журнала полей задачи не несёт, а
# `taskDetail()` отдаёт `fields` целиком. Так поля остаются ОБЫЧНЫМИ полями типа
# задачи (запись в БД) — правки пакета и релизного цикла не требуется.

TASK_THREAD_FIELD = "execution_thread"
TASK_IGNORE_FIELD = "poller_ignore"

# Поле — select с вариантами «Да»/«Нет», но значение приходит строкой и может быть
# проставлено руками через REST/MCP, поэтому принимаем и привычные синонимы.
IGNORE_TRUE_VALUES = {"да", "yes", "y", "true", "1", "on"}

# Поля задачи в пределах одного прохода: события одной карточки приходят пачкой
# (comment + move), а флаг игнора и временный топик лежат в одном ответе. Без кэша
# на карточку уходило бы по HTTP на каждое её событие.
_task_fields_cache: dict[str, dict] = {}


def task_fields(cfg: dict, event: dict) -> dict:
    """
    `fields` задачи из GET /tasks/{num}. Пустой словарь — задачи нет, полей нет или
    REST недоступен.

    Ошибку глотаем намеренно: оба поля-надстройки деградируют в «как будто не
    заполнены», то есть в штатное поведение. Сетевой сбой не повод ни отменять
    запуск задачи, ни, наоборот, замолчать по ней.
    """
    ref = str(event.get("num") or event.get("task_id") or "").strip()
    if not ref:
        return {}
    if ref in _task_fields_cache:
        return _task_fields_cache[ref]
    try:
        data = rest_get(cfg, "tasks/" + urllib.parse.quote(ref, safe="")) or {}
    except Exception as exc:  # noqa: BLE001 — сеть/права: деградируем в поведение без полей
        log(f"не удалось прочитать задачу {ref}: {exc} — работаю без полей задачи")
        _task_fields_cache[ref] = {}
        return {}
    fields = data.get("fields")
    fields = fields if isinstance(fields, dict) else {}
    _task_fields_cache[ref] = fields
    return fields


def parse_ignore_flag(raw) -> bool:
    """
    Значение поля `poller_ignore` → игнорировать ли задачу.

    True только на явном «Да» (и синонимах). Пусто, «Нет» и любое непонятное
    значение — работаем как обычно: fail-open. Лишний trigger оператор увидит и
    погасит, а проглоченный запуск не виден никому — тот же принцип, что у гейта
    стадий без флагов колонок.
    """
    if raw is None or isinstance(raw, (list, dict)):
        return False
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() in IGNORE_TRUE_VALUES


def task_ignored(cfg: dict, event: dict) -> tuple[bool, str]:
    """(игнорировать?, исходное значение поля) — значение нужно в лог, чтобы было
    видно, ЧЕМ задача выключена."""
    raw = task_fields(cfg, event).get(TASK_IGNORE_FIELD)
    return parse_ignore_flag(raw), ("" if raw is None else str(raw))


def parse_execution_thread(raw) -> tuple[int, str]:
    """
    Значение поля задачи → (thread, reason).

    reason: '' — валидный override; 'empty' — поля нет/пусто (нормальный fallback
    на дефолт проекта); 'invalid' — заполнено мусором.

    Мусор НЕ уходит в дефолт молча: карточка явно пыталась в другой топик, и тихая
    подмена адресата хуже, чем алерт (ToR, «Поведение poller»).
    """
    if raw is None:
        return 0, "empty"
    text = str(raw).strip()
    if not text:
        return 0, "empty"
    if not re.fullmatch(r"\d+", text) or int(text) <= 0:
        return 0, "invalid"
    return int(text), ""


def task_override_thread(cfg: dict, event: dict) -> tuple[int, str, str]:
    """
    Временный топик задачи, если задан. (thread, reason, raw): reason как у
    parse_execution_thread, raw — исходное значение поля (нужно в тексте алерта,
    чтобы Менеджер видел, что именно вписано, и не ходил за этим в карточку).

    Недоступный REST → 'empty': сетевой сбой не повод отменять запуск задачи,
    уходим в дефолт проекта (та же логика, что для протухшей карты проектов).
    """
    raw = task_fields(cfg, event).get(TASK_THREAD_FIELD)
    thread, reason = parse_execution_thread(raw)
    return thread, reason, ("" if raw is None else str(raw))


# Шаблоны триггера по ключу «<действие>_<роль>». Стадия входит в текст как значение
# ({to}); инструкция для конкретной стадии приходит из mxBoard column.description и
# добавляется ниже отдельным блоком. Переопределяются в [texts] конфига по тем же ключам.
TEXT_DEFAULTS = {
    "move_executor": ("Задача {tag} «{title}» переведена в стадию «{to}» ({actor}) — ты исполнитель, "
                      "следующий ход твой. Прочитай карточку в mxBoard, пойми, что ждут на этой "
                      "стадии, сделай работу и переведи карточку дальше с комментарием."),
    "move_manager": ("Исполнитель перевёл задачу {tag} «{title}» в стадию «{to}». Проверь результат "
                     "в карточке mxBoard и подготовь отчёт оператору."),
    "comment_executor": ("Новый комментарий к задаче {tag} «{title}» от {actor}: {preview} "
                         "Ты исполнитель — учти в работе и ответь комментарием в mxBoard, "
                         "упомянув адресата по логину («@{actor}»): комментарий без "
                         "упоминания никого не будит."),
    "comment_manager": ("Исполнитель прокомментировал задачу {tag} «{title}» ({actor}): {preview} "
                        "Ответь в карточке mxBoard (упомяни адресата по логину, «@{actor}» — "
                        "комментарий без упоминания никого не будит) или сделай следующий ход."),
}


def compose_text(cfg: dict, role: str, event: dict, meta: dict | None = None) -> str:
    num = event.get("num") or ("#" + str(event.get("task_id")))
    tag = num if str(num).startswith("#") else "#" + str(num)
    action = str(event.get("action") or "")
    stage = str(event.get("to") or event.get("task_stage") or "")
    stage_prompt = ""
    if meta:
        descriptions = meta.get("stage_descriptions") or {}
        if isinstance(descriptions, dict):
            stage_prompt = str(descriptions.get(stage) or "").strip()
    fields = {
        "tag": tag,
        "title": event.get("title") or "",
        "actor": event.get("actor") or "",
        "to": stage,
        "preview": (event.get("note") or "").strip(),
        "action": action,
        "stage_prompt": stage_prompt,
    }
    key = f"{action}_{role}"
    texts = cfg.get("texts") or {}
    tpl = texts.get(key) or TEXT_DEFAULTS.get(key, "Событие «{action}» по задаче {tag} «{title}».")
    text = tpl.format(**fields)
    # Признак очереди. Без него агент не отличает карточку в реальной очереди (её
    # закрывает Менеджер сам, иначе очередь встанет) от одиночной, где перевод в
    # `done` требует разрешения оператора. 05.09.2026 карточка с queue_id = 0 была
    # закрыта автоматически именно потому, что признак до Тимлида не доходил.
    queue_id = int(event.get("queue") or 0)
    text += (
        f"\n\nОчередь: id {queue_id} — карточка стоит в очереди, поэтому переводи "
        "КАРТОЧКУ в `done` после проверки результата, не спрашивая оператора. "
        "Саму очередь не трогай: `queue_remove` не вызывать."
        if queue_id
        else "\n\nОчередь: нет — карточка одиночная, перевод в `done` только по "
             "явному разрешению оператора."
    )
    # Как читать карточку. Лента комментариев — самая тяжёлая часть ответа `task_get`
    # (замер 05.09.2026: 97% объёма, 41k символов против 3,6k), и до mxBoard 3.3.0 она
    # целиком возвращалась в контекст обоих агентов при каждом чтении. С 3.3.0 дефолт —
    # последний комментарий и счётчик, поэтому напоминаем добирать непрочитанное точечно.
    text += (
        "\n\nЧтение карточки: работай по тексту побудки. Нужна карточка — `task_get` "
        "отдаёт шапку, состояние и последний комментарий; непрочитанное добирай "
        "`comments=since:<id последнего прочитанного>`, а `comments=all` бери, только "
        "когда правда нужна вся переписка."
    )
    if stage_prompt and stage_prompt not in text:
        text += f"\n\nИнструкция стадии «{stage}»:\n{stage_prompt}"
    if role == ROLE_EXECUTOR and not stage_prompt and EXECUTOR_REPORT_INSTRUCTION not in text:
        text += EXECUTOR_REPORT_INSTRUCTION
    return text


def mentioned_logins(note: str | None) -> set[str]:
    """Логины из `@упоминаний` комментария, в нижнем регистре."""
    return {m.lower() for m in MENTION_RE.findall(note or "")}


def comment_roles_by_mention(event: dict) -> tuple[list[str] | None, str]:
    """
    Роли-адресаты комментария по `@логин`. Возвращает (роли, причина-для-лога).

    `None` вместо списка — «правило неприменимо, решай как раньше»: событие без
    логинов участников (пакет mxBoard старее 3.2.0) или упомянут кто-то, кого в
    карточке нет. Fail-open здесь принципиален: молча оглохнуть на всех проектах
    хуже, чем разбудить лишний раз.
    """
    assignee_login = str(event.get("assignee") or "").strip().lower()
    author_login = str(event.get("author") or "").strip().lower()
    if not assignee_login and not author_login:
        return None, "в событии нет логинов участников (старый mxBoard)"

    mentions = mentioned_logins(event.get("note"))
    if not mentions:
        return [], "комментарий без @упоминания"

    actor = int(event.get("actor_id") or 0)
    roles: list[str] = []
    # Себя не будим: автор упоминания и так в курсе, а его собственный ход
    # комментарием и закончился.
    if assignee_login in mentions and actor != int(event.get("assignee_id") or 0):
        roles.append(ROLE_EXECUTOR)
    if author_login in mentions and actor != int(event.get("author_id") or 0):
        roles.append(ROLE_MANAGER)
    if roles:
        return roles, "адресовано по @упоминанию: " + ", ".join(roles)
    if (assignee_login in mentions) or (author_login in mentions):
        # Упомянут ровно тот, кто и писал комментарий.
        return [], "упомянут сам автор комментария"
    return None, f"упомянуты не участники карточки ({', '.join(sorted(mentions))})"


def targets_for_event(cfg: dict, event: dict, meta: dict,
                      ignore_mentions: bool = False) -> list[tuple[int, str, str]]:
    """
    Список (thread_id, text, role) для события. Пусто — будить некого.

    Базовое правило одно на оба события (`move` и `comment`): кто сделал ход, тот
    ход и закончил — будим ВТОРОГО участника задачи. Названия промежуточных стадий
    в решении не участвуют вообще; молчат только начальная и финальная стадии, чьи
    ключи приходят из данных доски (meta), а не из кода.

    Для `comment` поверх этого действует адресация по `@логин` (решение оператора
    05.09.2026): будить должна смена стадии, а комментарий — только того, кого в
    нём назвали. Комментарий без упоминания не будит никого; чтобы задача не зависла
    молча, вызывающий кладёт его в pending-watchdog и позже переигрывает это же
    событие с `ignore_mentions=True` — то есть по базовому правилу.
    """
    action = event.get("action")
    # `create` никого не будит: карточка падает в начальную стадию, где постановка ещё
    # дорабатывается. Работу открывает первый ручной ход автора.
    if action not in ("move", "comment"):
        return []
    # `close` до этой ветки не доходит и доходить не должен: закрытая карточка не
    # будит никого независимо от того, прочитался ли гейт стадий (при HTTP-ошибке
    # /columns гейт отключается, и close начал бы будить обоих участников).

    # Для `move` стадия события — целевая колонка; для `comment` — текущая стадия
    # карточки (REST отдаёт её с mxBoard 2.4.1). Пустая — старая версия пакета: тогда
    # не гейтим, иначе молча оглохнем на всех проектах.
    stage = str(event.get("to") or event.get("task_stage") or "").strip()
    silent = {s for s in (meta.get("start_stage"), meta.get("final_stage")) if s}
    if stage and stage in silent:
        return []

    actor = int(event.get("actor_id") or 0)
    author = int(event.get("author_id") or 0)
    assignee = int(event.get("assignee_id") or 0)

    if not assignee:
        log(f"ev#{event.get('id')}: у задачи {event.get('num')} нет исполнителя — будить некого")
        return []
    if author == assignee:
        # Задача сама на себя: второго участника не существует, handoff'а нет.
        return []

    roles: list[str] | None = None
    if action == "comment" and not ignore_mentions:
        roles, reason = comment_roles_by_mention(event)
        if roles is not None:
            log(f"ev#{event.get('id')}: {reason}")
            if not roles:
                # Отметка для watchdog'а: разбудить позже, если по задаче так ничего
                # и не произошло. Ставим только на «никто не упомянут» — при явном
                # упоминании самого себя автор комментария сознательно не звал никого.
                event["_mention_pending"] = reason == "комментарий без @упоминания"
        else:
            log(f"ev#{event.get('id')}: {reason} — работаем по базовому правилу")

    if roles is None:
        if actor == assignee:
            roles = [ROLE_MANAGER]
        else:
            if actor != author:
                # Оператор или третий участник доски. Сторонний ход — это почти всегда
                # вводная в работу, а не приёмка, поэтому адресат — исполнитель.
                log(f"ev#{event.get('id')}: actor={actor} не автор и не исполнитель задачи "
                    f"{event.get('num')} — будим исполнителя")
            roles = [ROLE_EXECUTOR]

    targets: list[tuple[int, str, str]] = []
    for role in roles:
        text = compose_text(cfg, role, event, meta)
        if role == ROLE_MANAGER:
            # Тимлид всегда в своём топике: ни дефолт проекта, ни временный топик задачи
            # ему не подходят — он ведёт инженерный workflow по всем проектам.
            thread = service_manager_thread(cfg)
            if not thread:
                log(f"ev#{event.get('id')}: некуда будить Тимлида (teamlead_thread/manager_thread не задан)")
                continue
            targets.append((thread, text, role))
        else:
            targets.append((int(meta.get("thread") or 0), text, role))
    return targets


def event_task_key(event: dict) -> str:
    """Стабильный ключ задачи внутри batch: task_id предпочтительнее человеко-num."""
    task_id = int(event.get("task_id") or 0)
    return f"id:{task_id}" if task_id else f"num:{event.get('num') or ''}"


def coalesced_comment_ids(events: list[dict], window_seconds: int = DEFAULT_COMMENT_MOVE_COALESCE_SECONDS) -> set[int]:
    """
    Комментарий и сразу следующий move — один логический handoff.

    Агенты обычно пишут пояснение и тут же двигают карточку. Если будить на оба
    события, второй trigger догоняет адресата уже после смены стадии и создаёт
    самоподдерживающийся шум. Оставляем move: в нём есть целевая стадия и её prompt.
    """
    moved_after: dict[tuple[str, int], int] = {}
    skipped: set[int] = set()
    for event in reversed(events):
        action = str(event.get("action") or "")
        key = (event_task_key(event), int(event.get("actor_id") or 0))
        if action in MOVE_ACTIONS:
            moved_after[key] = int(event.get("createdon") or 0)
        elif action == "comment" and key in moved_after:
            ev_id = int(event.get("id") or 0)
            comment_ts = int(event.get("createdon") or 0)
            move_ts = moved_after[key]
            close_enough = (
                comment_ts <= 0 or move_ts <= 0 or window_seconds <= 0
                or 0 <= move_ts - comment_ts <= window_seconds
            )
            if ev_id and close_enough:
                skipped.add(ev_id)
    return skipped


def superseded_event_ids(events: list[dict]) -> set[int]:
    """
    Пачка однотипных событий одной задачи от одного актора → одна побудка.

    Агент за ход может двинуть карточку дважды или дописать несколько
    комментариев подряд; адресат один и тот же, а побудок он получал столько же,
    сколько событий, и каждая стоила ему полного перечитывания контекста.
    Оставляем последнее событие ключа: в нём актуальная стадия и свежий текст.

    Ключ намеренно узкий — задача + действие + актор. Смешивать разные действия
    нельзя (`comment` и `move` адресуются разным ролям, их схлопывает отдельное
    правило `coalesced_comment_ids`), разных акторов — тоже: два участника,
    сказавшие своё, это два разных хода.
    """
    last: dict[tuple[str, str, int], int] = {}
    for event in events:
        action = str(event.get("action") or "")
        if action not in HANDOFF_ACTIONS:
            continue
        ev_id = int(event.get("id") or 0)
        if not ev_id:
            continue
        last[(event_task_key(event), action, int(event.get("actor_id") or 0))] = ev_id
    keep = set(last.values())
    return {
        int(e.get("id") or 0)
        for e in events
        if str(e.get("action") or "") in HANDOFF_ACTIONS
        and int(e.get("id") or 0)
        and int(e.get("id") or 0) not in keep
    }


def is_queue_autostart(event: dict) -> bool:
    """Переход, сделанный не человеком и не агентом, а самим mxBoard.

    Закрывая карточку, `QueueService` двигает следующую задачу очереди в
    стартовую колонку в той же транзакции и помечает событие каналом `queue`.
    """
    return str(event.get("action") or "") == "move" and str(event.get("channel") or "") == "queue"


def should_defer_queue_autostart(cfg: dict, event: dict, now: float | None = None, *,
                                 db_path: str | None = None, chat_id: int = 0,
                                 thread_id: int = 0) -> bool:
    """Придержать автозапуск очереди, пока закрываются сеансы по прошлой карточке.

    Событие приходит в ту же секунду, что и `close`, а закрытие сеанса поллер
    только запрашивает — доводит его бот. Отдать побудку сразу значит запустить
    новую задачу в контексте предыдущей, ровно от чего мы и закрываем сеанс.

    Ждём не таймер, а факт: пока сеанс топика исполнителя жив (или его закрытие
    только запрошено), побудку держим. Таймера мало — заявка на закрытие ждёт
    освобождения топика и может висеть минутами, а побудка, отданная раньше, сама
    делает топик занятым, и закрытие приезжает уже ПОСЛЕ старта новой карточки.
    Без `thread_id` (нет карты проекта, старый вызов) остаётся прежняя задержка по
    времени события. Сверху — потолок `queue_start_max_wait_seconds`.
    """
    if not is_queue_autostart(event):
        return False
    createdon = int(event.get("createdon") or 0)
    if createdon <= 0:
        return False
    waited = (now if now is not None else time.time()) - createdon
    max_wait = int(cfg.get("queue_start_max_wait_seconds",
                           DEFAULT_QUEUE_START_MAX_WAIT_SECONDS))
    if max_wait > 0 and waited >= max_wait:
        log(f"автозапуск очереди отдан без подтверждённого закрытия сеанса: "
            f"жду уже {int(waited)}s (потолок {max_wait}s)")
        return False
    if db_path and thread_id:
        return session_open(db_path, chat_id, thread_id)
    delay = int(cfg.get("queue_start_delay_seconds", DEFAULT_QUEUE_START_DELAY_SECONDS))
    if delay <= 0:
        return False
    return waited < delay


def is_start_ack_comment(event: dict) -> bool:
    """Технический ack исполнителя не является handoff'ом автору."""
    if str(event.get("action") or "") != "comment":
        return False
    if int(event.get("actor_id") or 0) != int(event.get("assignee_id") or 0):
        return False
    return bool(START_ACK_RE.fullmatch((event.get("note") or "").strip()))


def should_defer_comment(cfg: dict, event: dict, now: float | None = None) -> bool:
    """
    Задержать свежий одиночный comment, чтобы успеть схлопнуть пару comment+move.

    Cursor линейный: если comment уже обработан, следующий move не сможет отменить
    созданный trigger. Поэтому свежие comment'ы без видимого move держим короткое окно.
    """
    if str(event.get("action") or "") != "comment":
        return False
    createdon = int(event.get("createdon") or 0)
    if createdon <= 0:
        return False
    debounce = int(cfg.get("comment_debounce_seconds", DEFAULT_COMMENT_DEBOUNCE_SECONDS))
    if debounce <= 0:
        return False
    return (now if now is not None else time.time()) - createdon < debounce


def enqueue_trigger(db_path: str, chat_id: int, thread_id: int, text: str,
                    source: str = "mxboard", role: str | None = None) -> int:
    """role — кому адресован триггер (ROLE_EXECUTOR | ROLE_MANAGER).

    Jarvis читает его в ask_user: исполнителю, работающему по задаче доски,
    вопросы в чат запрещены — весь диалог идёт комментариями в карточке.
    Колонка появилась в bot_state.db 2026-07-22; на неперезапущенном боте её
    ещё нет, поэтому падаем обратно на INSERT без роли — потерять триггер
    хуже, чем не проставить роль.
    """
    now = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(db_path, timeout=15)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        try:
            cur = conn.execute(
                "INSERT INTO agent_triggers(chat_id, thread_id, text, source, role, "
                "status, created_at) VALUES (?, ?, ?, ?, ?, 'pending', ?)",
                (chat_id, thread_id, text, source, role, now),
            )
        except sqlite3.OperationalError:
            log("agent_triggers.role отсутствует — пишу триггер без роли")
            cur = conn.execute(
                "INSERT INTO agent_triggers(chat_id, thread_id, text, source, status, created_at) "
                "VALUES (?, ?, ?, ?, 'pending', ?)",
                (chat_id, thread_id, text, source, now),
            )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


def topic_busy(db_path: str, chat_id: int, thread_id: int) -> bool:
    """Идёт ли сейчас работа по топику: незавершённая задача или триггер.

    Активный процесс агента виден только боту (`active_procs` у него в памяти),
    но строка очереди, ради которой этот процесс запущен, лежит в базе — по ней
    занятость и определяем. Ошибка чтения трактуется как «занят»: лишний такт
    ожидания дешевле, чем убитый посреди хода агент.
    """
    try:
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            for table in ("jobs", "agent_triggers"):
                row = conn.execute(
                    f"SELECT 1 FROM {table} WHERE chat_id = ? AND thread_id = ? "
                    "AND status IN ('pending', 'in_progress') LIMIT 1",
                    (chat_id, thread_id),
                ).fetchone()
                if row:
                    return True
        finally:
            conn.close()
    except sqlite3.Error as exc:
        log(f"не смог проверить занятость топика {thread_id}: {exc} — считаю занятым")
        return True
    return False


def session_open(db_path: str, chat_id: int, thread_id: int) -> bool:
    """Жив ли сеанс топика (или его закрытие ещё не доведено ботом).

    Закрытым считаем только полностью погашенный сеанс: `last_activity_at IS NULL`
    и снятый `close_requested` — до этого момента топик ещё отвечает старым
    контекстом. Ошибка чтения — «открыт»: лучше придержать побудку, потолок
    ожидания всё равно не даст ей зависнуть.
    """
    try:
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            row = conn.execute(
                "SELECT last_activity_at, close_requested FROM sessions "
                "WHERE chat_id = ? AND thread_id = ?",
                (chat_id, thread_id),
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error as exc:
        log(f"не смог проверить сеанс топика {thread_id}: {exc} — считаю открытым")
        return True
    if row is None:
        return False
    return row[0] is not None or row[1] is not None


def request_session_close(db_path: str, chat_id: int, thread_id: int) -> bool:
    """Пометить сеанс топика на закрытие. False — сеанса нет или он уже закрыт.

    Дальше работает бот (`close_requests_worker`): гасит процессы топика, чего
    поллер сделать не может, и пишет в топик уведомление. Поле `close_requested`
    появилось в sessions 2026-07; на старой базе колонки нет — тогда молча
    отступаем, закрытие сеанса не настолько критично, чтобы ронять проход.
    """
    now = datetime.now(timezone.utc).isoformat()
    try:
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            cur = conn.execute(
                "UPDATE sessions SET close_requested = ?, updated_at = ? "
                "WHERE chat_id = ? AND thread_id = ? AND last_activity_at IS NOT NULL "
                "AND close_requested IS NULL",
                (now, now, chat_id, thread_id),
            )
            conn.commit()
            return cur.rowcount > 0
        finally:
            conn.close()
    except sqlite3.Error as exc:
        log(f"не смог запросить закрытие сеанса в топике {thread_id}: {exc}")
        return False


# Антиспам эскалаций: причина одна на проект, а событий по нему может прийти пачка —
# Менеджеру нужен один тикет «привяжите проект», а не три. Состояние в памяти:
# после рестарта возможен один лишний алерт на проект, это дешевле персиста.
_alerted: dict[str, float] = {}


def service_manager_thread(cfg: dict) -> int:
    """Thread for manager-side engineering events.

    `teamlead_thread` is the new target. `manager_thread` remains a compatible
    fallback while existing installs migrate from Manager to Secretary+Teamlead.
    """
    return int(cfg.get("teamlead_thread") or cfg.get("manager_thread", 0) or 0)


def alert_manager(cfg: dict, event: dict, sent_this_pass: int, kind: str = "unmapped") -> bool:
    """
    Разбудить Тимлида: маршрут не построен. True — trigger создан (или сымитирован).
    Гасится на alert_cooldown и потолком на один проход.

    kind='unmapped' — у проекта нет привязки; ключ гашения — project_key, потому что
    причина одна на проект и Менеджеру нужен один тикет, а не пачка.
    kind='bad_override' — у задачи кривой execution_thread; ключ гашения — сама
    задача: чинить надо конкретную карточку, и соседние задачи проекта тут ни при чём.
    """
    project_key = str(event.get("project_key") or "")
    key = project_key if kind == "unmapped" else f"task:{event.get('num') or event.get('task_id')}"
    ev_id = int(event.get("id") or 0)
    now = time.monotonic()
    cooldown = int(cfg.get("alert_cooldown", 3600))

    num = event.get("num") or ("#" + str(event.get("task_id")))
    reason_log = (
        f"no jarvis thread/project mapping for project_key={project_key}"
        if kind == "unmapped"
        else f"invalid {TASK_THREAD_FIELD} on task {num}"
    )

    if now - _alerted.get(key, -1e9) < cooldown:
        log(f"ev#{ev_id}: {reason_log} — SKIPPED (алерт подавлен, cooldown)")
        return False

    if sent_this_pass >= int(cfg.get("max_alerts_per_pass", 3)):
        log(f"ev#{ev_id}: {reason_log} — SKIPPED (потолок алертов за проход)")
        return False

    thread = service_manager_thread(cfg)
    if not thread:
        log(
            f"ev#{ev_id}: {reason_log} — SKIPPED "
            "(teamlead_thread/manager_thread не задан, эскалация отключена)"
        )
        return False

    if kind == "unmapped":
        text = (
            f"mxBoard poller: не могу найти проект «{project_key}» для задачи {num} "
            f"«{event.get('title') or ''}» (событие ev#{ev_id}, action={event.get('action')}). "
            f"Заполните описание проекта в mxBoard в формате «<путь к репозиторию>|<thread_id>», "
            f"например /home/user/projects/myproject|4242 — путь нужен исполнителю, "
            f"число после «|» поллеру. Переиграть это событие: откатить курсор на {ev_id - 1}."
        )
    else:
        text = (
            f"mxBoard poller: у задачи {num} «{event.get('title') or ''}» (проект «{project_key}», "
            f"событие ev#{ev_id}, action={event.get('action')}) поле {TASK_THREAD_FIELD} заполнено "
            f"неверно: «{event.get('_bad_override') or ''}». Ожидается целое положительное "
            f"thread_id временного топика либо пустое значение (тогда задача уйдёт в дефолтный "
            f"топик проекта). Задача НЕ запущена. Почините поле и переиграйте событие: "
            f"откатить курсор на {ev_id - 1}."
        )

    _alerted[key] = now
    if cfg.get("dry_run", False):
        log(f"[dry] АЛЕРТ → Тимлид (thread {thread}): {text[:100]}")
    else:
        trigger_id = enqueue_trigger(os.path.expanduser(cfg["jarvis_db"]),
                                     int(cfg["default_chat_id"]), thread, text,
                                     role=ROLE_MANAGER)
        log(f"trigger#{trigger_id} → Тимлид (thread {thread}): {reason_log} (ev#{ev_id})")
    return True


def deliver_event(cfg: dict, ev: dict, meta: dict, chat_id: int, db_path: str, dry: bool,
                  alerts: int, ignore_mentions: bool = False) -> tuple[int, int]:
    """
    Вычислить адресатов события и поставить триггеры. Возвращает (доставлено, алертов).

    Вынесено из process_once, чтобы watchdog переигрывал отложенный комментарий тем
    же кодом, а не своей копией правил про ignore-флаг и временный топик.
    """
    delivered = 0
    targets = targets_for_event(cfg, ev, meta, ignore_mentions=ignore_mentions)
    # Поля задачи спрашиваем ТОЛЬКО когда trigger реально будет: на событие,
    # которое и так никого не будит (create, начальная/финальная стадия,
    # ход в одиночку), лишний HTTP не нужен.
    if targets:
        ignored, ignore_raw = task_ignored(cfg, ev)
        if ignored:
            log(f"ev#{ev.get('id')}: {TASK_IGNORE_FIELD}={ignore_raw} — задача ведётся "
                f"вручную, trigger не нужен")
            targets = []
    # Временный топик — только ради исполнителя: Менеджеру override не
    # адресован. Второго HTTP не будет, поля уже в кэше прохода.
    if any(role == ROLE_EXECUTOR for _, _, role in targets):
        override, ov_reason, ov_raw = task_override_thread(cfg, ev)
        if ov_reason == "invalid":
            # Тихий откат в дефолт запустил бы задачу не в том топике —
            # ровно то, чего override должен был избежать. Молчать нельзя.
            ev["_bad_override"] = ov_raw
            if alert_manager(cfg, ev, alerts, kind="bad_override"):
                alerts += 1
            targets = []
        elif override:
            log(f"ev#{ev.get('id')}: {TASK_THREAD_FIELD}={override} — временный топик "
                f"вместо дефолтного {meta.get('thread')}")
            targets = [(override if role == ROLE_EXECUTOR else th, text, role)
                       for th, text, role in targets]

    for thread_id, text, role in targets:
        if dry:
            log(f"[dry] trigger → thread {thread_id} ({role}): {text[:80]}")
        else:
            trigger_id = enqueue_trigger(db_path, chat_id, thread_id, text, role=role)
            log(f"trigger#{trigger_id} → thread {thread_id} (ev#{ev.get('id')} {ev.get('action')} "
                f"{ev.get('project_key')}/{ev.get('num')})")
        delivered += 1
    return delivered, alerts


def is_task_closed(event: dict, meta: dict) -> bool:
    """Карточка переведена в финальную стадию проекта.

    `action = close` — прямое заявление доски о закрытии: ему верим без сверки с
    `final_stage`, иначе закрытие теряется, когда колонки проекта не прочитались.
    Ветка с `move` остаётся для досок, которые отдельного action не шлют.
    """
    action = str(event.get("action") or "")
    if action == "close":
        return True
    if action != "move":
        return False
    final = str(meta.get("final_stage") or "").strip()
    return bool(final) and str(event.get("to") or "").strip() == final


def executor_thread_for(cfg: dict, ev: dict, meta: dict) -> int:
    """Топик, в котором работает исполнитель по этой карточке: временный из
    `execution_thread`, иначе дефолтный топик проекта. 0 — топика нет."""
    override, ov_reason, _ = task_override_thread(cfg, ev)
    if ov_reason != "invalid" and override:
        return int(override)
    return int(meta.get("thread") or 0)


def schedule_session_closes(cfg: dict, ev: dict, meta: dict) -> list[dict]:
    """
    Заявки на закрытие сеансов обоих участников закрытой карточки.

    Отработанная карточка — весь контекст сеанса: постановка, лента комментариев,
    разведка по коду. Дальше он только переносится в следующую задачу и оплачивается
    заново каждым ходом. Закрываем сеанс исполнителя (топик задачи или дефолтный
    топик проекта) и сеанс Тимлида — оба всё равно перезапускаются первым же
    следующим триггером, уже с чистым контекстом.
    """
    threads: list[dict] = []
    exec_thread = executor_thread_for(cfg, ev, meta)
    if exec_thread:
        threads.append({"thread": exec_thread, "who": ROLE_EXECUTOR})
    manager_thread = service_manager_thread(cfg)
    if manager_thread:
        threads.append({"thread": manager_thread, "who": ROLE_MANAGER})
    now = time.time()
    return [dict(t, task=event_task_key(ev), num=str(ev.get("num") or ""), at=now) for t in threads]


def flush_session_closes(cfg: dict, chat_id: int, db_path: str, dry: bool,
                         new_items: list[dict], now: float | None = None) -> int:
    """
    Исполнить заявки на закрытие сеансов, пропуская занятые топики.

    Топик занят — по нему прямо сейчас идёт ход (обычно это сам Тимлид, который
    только что и закрыл карточку). Убивать его посреди работы нельзя, поэтому
    заявка ждёт следующего прохода. Через `close_wait_seconds` заявка снимается:
    топик, не освободившийся за полчаса, занят уже не этой карточкой.
    """
    stored = read_close_pending(cfg)
    items = stored + list(new_items)
    if not items:
        return 0
    now = now if now is not None else time.time()
    wait = int(cfg.get("close_wait_seconds", DEFAULT_CLOSE_WAIT_SECONDS))
    closed = 0
    keep: list[dict] = []
    for item in items:
        thread = int(item.get("thread") or 0)
        if not thread:
            continue
        waited = now - float(item.get("at") or now)
        if dry:
            log(f"[dry] закрытие сеанса → thread {thread} ({item.get('who')}, "
                f"задача {item.get('num')})")
            closed += 1
            continue
        if topic_busy(db_path, chat_id, thread):
            if wait > 0 and waited > wait:
                log(f"закрытие сеанса в топике {thread} снято: топик занят "
                    f"{int(waited)}s, это уже не задача {item.get('num')}")
                continue
            keep.append(item)
            continue
        if request_session_close(db_path, chat_id, thread):
            log(f"сеанс топика {thread} ({item.get('who')}) помечен на закрытие "
                f"после закрытия задачи {item.get('num')}")
            closed += 1
        else:
            log(f"сеанс топика {thread} ({item.get('who')}) закрывать нечего "
                f"(уже закрыт или закрытие запрошено)")
    # Сравниваем с тем, что лежало на диске: новые заявки, целиком уехавшие в
    # ожидание, равны `items`, но файлу о них ещё ничего не известно.
    if keep != stored:
        write_close_pending(cfg, keep)
    return closed


def flush_comment_watchdog(cfg: dict, chat_id: int, db_path: str, dry: bool,
                           settled: set[str], alerts: int,
                           now: float | None = None) -> tuple[int, int]:
    """
    Переиграть отложенные комментарии без упоминания, на которые никто не отреагировал.

    Комментарий без `@логин` намеренно никого не будит — но если по задаче с тех пор
    так ничего и не произошло, молчание превращается в зависшую карточку. Через окно
    `comment_watchdog_seconds` событие доставляется по базовому правилу.
    """
    window = int(cfg.get("comment_watchdog_seconds", DEFAULT_COMMENT_WATCHDOG_SECONDS))
    pending = read_pending(cfg)
    if not pending:
        return 0, alerts
    now = now if now is not None else time.time()
    delivered = 0
    keep: list[dict] = []
    for item in pending:
        ev = item.get("event") or {}
        if item.get("task") in settled:
            log(f"watchdog: ev#{ev.get('id')} снят — по задаче {ev.get('num')} уже был ход")
            continue
        if window <= 0 or now - float(item.get("at") or 0) < window:
            keep.append(item)
            continue
        try:
            meta, reason = resolve_project(cfg, str(ev.get("project_key") or ""))
            if reason in ("rest_error", "unmapped"):
                # Разбираться с непривязанным проектом — работа основного цикла,
                # он это уже сделал на самом событии. Держим до следующего прохода.
                keep.append(item)
                continue
            log(f"watchdog: ev#{ev.get('id')} — комментарий по задаче {ev.get('num')} "
                f"без реакции {int(now - float(item.get('at') or 0))}s, будим по базовому правилу")
            # Адресат должен понимать, почему его будят с задержкой и без упоминания.
            ev["note"] = ("(комментарий без @упоминания, по задаче с тех пор ничего не "
                          "происходило) " + str(ev.get("note") or "").strip())
            got, alerts = deliver_event(cfg, ev, meta, chat_id, db_path, dry, alerts,
                                        ignore_mentions=True)
            delivered += got
        except Exception as exc:  # noqa: BLE001 — одна кривая запись не должна рушить проход
            log(f"ОШИБКА watchdog на ev#{ev.get('id')}: {exc}")
    if len(keep) != len(pending):
        write_pending(cfg, keep)
    return delivered, alerts


def process_once(cfg: dict) -> int:
    since = read_cursor(cfg)
    data = fetch_events(cfg, since)
    events = data.get("events") or []

    chat_id = int(cfg["default_chat_id"])
    db_path = os.path.expanduser(cfg["jarvis_db"])
    dry = bool(cfg.get("dry_run", False))
    if not events:
        # Пустой проход — самый частый случай, и ровно в нём watchdog и должен
        # срабатывать: по задаче ничего не происходит, отложенный комментарий висит.
        _task_fields_cache.clear()
        got, _ = flush_comment_watchdog(cfg, chat_id, db_path, dry, set(), 0)
        # Закрытия, дожидавшиеся освобождения топика: пустой проход — как раз тот
        # момент, когда ход агента, скорее всего, уже закончился.
        flush_session_closes(cfg, chat_id, db_path, dry, [])
        return got

    delivered = 0
    alerts = 0
    interrupted = False
    # Задачи, по которым в этом проходе что-то произошло, и новые отложенные
    # комментарии — то и другое для watchdog'а в конце прохода.
    settled: set[str] = set()
    pending_new: list[dict] = []
    closes_new: list[dict] = []
    # Задачи, закрытые в этом проходе: их дальнейшие события никого не будят.
    closed_tasks: set[str] = set()
    skipped_comments = coalesced_comment_ids(
        events,
        int(cfg.get("comment_move_coalesce_seconds", DEFAULT_COMMENT_MOVE_COALESCE_SECONDS)),
    )
    superseded = superseded_event_ids(events)
    # Кэш полей живёт ровно один проход: карточку могли поправить между проходами.
    _task_fields_cache.clear()

    for ev in events:
        ev_id = int(ev.get("id") or 0)
        try:
            if str(ev.get("action") or "") in MOVE_ACTIONS:
                # Смена стадии закрывает вопрос по задаче, даже если сама никого не
                # разбудила (финальная стадия): отложенный комментарий уже неактуален.
                settled.add(event_task_key(ev))
            if event_task_key(ev) in closed_tasks:
                log(f"ev#{ev_id}: задача {ev.get('num')} закрыта в этом проходе — "
                    f"событие никого не будит")
                write_cursor(cfg, ev_id)
                continue
            if ev_id in skipped_comments:
                log(f"ev#{ev_id}: comment схлопнут с последующим move этой же задачи/актора")
                write_cursor(cfg, ev_id)
                continue
            if ev_id in superseded:
                log(f"ev#{ev_id}: перекрыт более поздним {ev.get('action')} этой же "
                    f"задачи/актора в этом же проходе")
                write_cursor(cfg, ev_id)
                continue
            if is_start_ack_comment(ev):
                log(f"ev#{ev_id}: технический стартовый ack исполнителя — trigger не нужен")
                write_cursor(cfg, ev_id)
                continue
            if should_defer_comment(cfg, ev):
                log(f"ev#{ev_id}: свежий comment — жду возможный move для схлопывания")
                interrupted = True
                break

            meta, reason = resolve_project(cfg, str(ev.get("project_key") or ""))
            if reason == "rest_error":
                # REST недоступен — это не «проект не привязан». Менеджера не будим,
                # но и курсор не двигаем: событие переиграется на следующем проходе.
                log(f"ev#{ev_id}: пропуск прохода — /projects недоступен, повтор позже")
                interrupted = True
                break
            if reason == "unmapped":
                # Флаг задачи гасит и алерт: по выключенной карточке поллеру нечего
                # сказать никому, а «не могу найти проект» — тоже реакция на неё.
                ignored, ignore_raw = task_ignored(cfg, ev)
                if ignored:
                    log(f"ev#{ev_id}: {TASK_IGNORE_FIELD}={ignore_raw} — задача ведётся "
                        f"вручную, алерт о непривязанном проекте не нужен")
                elif alert_manager(cfg, ev, alerts):
                    alerts += 1
            else:
                # Топик исполнителя спрашиваем только у автозапуска очереди:
                # executor_thread_for ходит в REST за полями задачи, обычному
                # событию этот запрос не нужен.
                if is_queue_autostart(ev) and should_defer_queue_autostart(
                    cfg, ev, db_path=db_path, chat_id=chat_id,
                    thread_id=executor_thread_for(cfg, ev, meta),
                ):
                    log(f"ev#{ev_id}: автозапуск очереди — жду закрытия сеанса "
                        f"исполнителя по предыдущей карточке")
                    interrupted = True
                    break
                if is_task_closed(ev, meta):
                    # Карточка закрыта: гасим отложенные комментарии по ней и
                    # заказываем закрытие сеансов обоих участников.
                    closed_tasks.add(event_task_key(ev))
                    closes_new.extend(schedule_session_closes(cfg, ev, meta))
                    log(f"ev#{ev_id}: задача {ev.get('num')} закрыта — сеансы участников "
                        f"на закрытие")
                got, alerts = deliver_event(cfg, ev, meta, chat_id, db_path, dry, alerts)
                delivered += got
                if got:
                    # По задаче был ход — отложенным комментариям по ней watchdog
                    # больше не нужен.
                    settled.add(event_task_key(ev))
                elif ev.pop("_mention_pending", False):
                    pending_new.append({
                        "event": {k: v for k, v in ev.items() if not k.startswith("_")},
                        "task": event_task_key(ev),
                        "at": time.time(),
                    })
        except Exception as exc:  # noqa: BLE001 — одно кривое событие не должно рушить цикл
            log(f"ОШИБКА на событии ev#{ev_id}: {exc}")
        # Курсор двигаем после КАЖДОГО события — краш переиграет максимум одно.
        if ev_id:
            write_cursor(cfg, ev_id)

    # Страховка: если бэкенд отдал курсор дальше последнего события (напр. пусто по фильтру).
    # При обрыве прохода — НЕ трогаем: иначе перепрыгнем необработанный хвост батча.
    if not interrupted:
        cursor = int(data.get("cursor") or since)
        if cursor > read_cursor(cfg):
            write_cursor(cfg, cursor)

    if pending_new:
        write_pending(cfg, read_pending(cfg) + pending_new)
    # Закрытие сеансов не ждёт конца батча: чем раньше уйдёт запрос, тем больше
    # шансов, что он отработает до автозапуска следующей карточки очереди.
    flush_session_closes(cfg, chat_id, db_path, dry, closes_new)
    if not interrupted:
        # На прерванном проходе settled неполон — лучше подождать следующего, чем
        # разбудить по задаче, ход по которой уже лежит в необработанном хвосте.
        got, alerts = flush_comment_watchdog(cfg, chat_id, db_path, dry, settled, alerts)
        delivered += got

    return delivered


def main() -> None:
    cfg = load_config()
    interval = int(cfg.get("poll_interval", 15))
    once = "--once" in sys.argv or bool(cfg.get("once", False))

    log(f"старт: config={cfg['_path']} interval={interval}s dry_run={cfg.get('dry_run', False)} "
        f"cursor={read_cursor(cfg)} teamlead_thread={cfg.get('teamlead_thread', 0)} "
        f"manager_thread={cfg.get('manager_thread', 0)}")

    # Прогрев карты: не обязателен (первое событие всё равно её наполнит), но сразу
    # показывает в логе, какие проекты привязаны — это экономит время при разборе.
    try:
        refresh_projects(cfg)
    except Exception as exc:  # noqa: BLE001 — не повод не стартовать
        log(f"стартовый прогрев карты проектов не удался: {exc}")

    while True:
        try:
            n = process_once(cfg)
            if n:
                log(f"обработано триггеров: {n}")
        except urllib.error.URLError as exc:
            log(f"сеть недоступна: {exc} — повтор через интервал")
        except Exception as exc:  # noqa: BLE001
            log(f"ЦИКЛ ОШИБКА: {exc}")
        if once:
            break
        time.sleep(interval)


if __name__ == "__main__":
    main()
