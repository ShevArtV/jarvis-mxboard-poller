#!/usr/bin/env python3
"""
jarvis-mxboard-poller — локальный PULL-мост «mxBoard → Jarvis».

Зачем именно pull. Сайт mxBoard живёт на внешнем хостинге, Jarvis — на этой машине
за NAT. Прямой push (плагин MODX → Jarvis) потребовал бы выставить Jarvis наружу
(тоннель + открытый триггер запуска агентов). Вместо этого поллер, запущенный рядом с
Jarvis, сам ходит на ПУБЛИЧНЫЙ REST mxBoard, читает ленту журнала по курсору и пишет
задание прямо в локальную SQLite Jarvis (jobs) — без всякой экспозиции.

Что делает. Раз в poll_interval секунд:
  GET <rest_url>?path=events&since=<cursor>  (Bearer = токен менеджера) →
  каждое событие (создание / смена стадии / комментарий) по правилам маршрутизации →
  текст-триггер → INSERT в jobs(status='pending') нужного топика Telegram.
Watcher Jarvis подхватывает pending job и запускает агента в этом топике — ровно как
если бы оператор написал туда сообщение.

Маршрутизация (конфиг, не хардкод):
  - create                 → роль executor (исполнитель)
  - move → plan            → manager   (одобрить/скорректировать план)
  - move → confirm         → executor  (реализовать согласованный план)
  - move → review          → manager   (код-ревью; вернуть в in_progress при правках)
  - move → in_progress     → executor  (возврат в работу)
  - comment                → участник {author, assignee}, который НЕ автор комментария
Привязка проекта к топику живёт В САМОМ mxBoard, не в конфиге: описание проекта
(`description`) имеет вид `<путь к репозиторию>|<thread_id>`, например
`/home/user/projects/myproject|9411`. Путь нужен исполнителю (по нему он
понимает, где лежит код), число после `|` — нам. Поллер лениво строит карту
`project.key -> thread_id` из GET /projects и обновляет её, когда встречает
незнакомый ключ. Поэтому новый проект (или исправленное описание) подхватывается
БЕЗ рестарта службы — достаточно отредактировать описание в UI mxBoard.
Роли executor/manager идут в один топик проекта, различаясь текстом-триггером.

Временный топик задачи. Один постоянный топик на проект плохо держит параллельную
работу: пока в нём идёт объёмная фича, срочный багфикс ждать не должен. Поэтому у
задачи есть необязательное поле `execution_thread` — если оно заполнено валидным
thread_id, job уходит туда вместо дефолтного топика проекта. Значение читается из
GET /tasks/{num} (событие журнала полей задачи не несёт). Приоритет:
    task.execution_thread → project.description → алерт Менеджеру
Пустое поле — штатный fallback на дефолт проекта; заполненное мусором НЕ падает в
дефолт молча, а даёт алерт: карточка явно просилась в другой топик.

Если привязки нет ни в карте, ни после обновления — событие не теряется молча:
поллер ставит job в топик Менеджера с ev_id/project_key/num/action, чтобы можно
было заполнить описание и при необходимости переиграть событие вручную.

Идемпотентность: курсор (id последнего обработанного события журнала) хранится в
state_file и продвигается после каждого события. Один и тот же лог не порождает двух
заданий (кроме краша ровно между enqueue и записью курсора — тогда одно повторное).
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

def config_candidates() -> list:
    """
    Порядок поиска конфига. `--config PATH` — первым, чтобы изолированный прогон
    (смоук на копии с dry_run) не мог молча взять боевой config.toml: ровно это
    однажды и случилось — «сухой» тест создал реальный job.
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

# Роль, назначаемая по ключу целевой колонки (move) и псевдо-ключу 'create'.
# Правила «стадия → кого будим». Ключ `create` намеренно отсутствует: постановка задачи
# НЕ запускает исполнителя. Работу открывает ручной перевод карточки в `to_start` — это
# гейт запуска агента, который может быть занят или без токенов. Второй гейт — `confirm`
# (автор одобрил план, можно реализовывать). `in_progress` тоже не будит никого: туда
# карточку двигает сам исполнитель, уведомлять некого.
DEFAULT_RULES = {
    "to_start": "executor",
    "plan": "manager",
    "confirm": "executor",
    "review": "manager",
}

# Стадии, на которых работа ещё не открыта: комментарий здесь — доработка постановки,
# исполнителя дёргать нельзя, иначе гейт `to_start` обходится обычным комментарием.
STAGES_BEFORE_START = {"backlog"}

# Стадии, на которых карточка уже закрыта или снята: будить по ним тоже незачем.
STAGES_CLOSED = {"done", "cancel"}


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


def rest_get(cfg: dict, path: str, **params) -> dict:
    """GET к REST mxBoard. Возвращает data; бросает при HTTP/логической ошибке."""
    # ?path= — фолбэк-маршрутизация rest.php (не зависит от PATH_INFO хостинга).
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


# ── Карта project.key → thread_id ───────────────────────────────────────────────
# Источник истины — описание проекта в mxBoard. Живёт в памяти процесса и
# обновляется лениво: только когда встретился незнакомый ключ (и не чаще
# projects_refresh_min_interval). Никакого [projects.*] в конфиге больше нет.

_project_threads: dict[str, int] = {}
_last_refresh: float = 0.0


def parse_thread(description: str) -> int:
    """
    Описание проекта = `<путь к репозиторию>|<thread_id>`, например
    `/home/user/projects/myproject|9411`. Путь нужен исполнителю (без него
    работать негде — knowledge-base/manager/task-workflow.md), номер топика — нам.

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


def refresh_projects(cfg: dict) -> None:
    """Перечитать /projects в карту. Бросает наверх — вызывающий решает, что делать."""
    global _last_refresh
    _last_refresh = time.monotonic()
    fresh: dict[str, int] = {}
    for p in rest_get(cfg, "projects") or []:
        thread = parse_thread(str(p.get("description") or ""))
        if thread:
            fresh[str(p.get("key") or "")] = thread
    _project_threads.clear()
    _project_threads.update(fresh)
    log(f"карта проектов обновлена: {len(fresh)} привязок ({', '.join(sorted(fresh)) or '—'})")


def resolve_thread(cfg: dict, project_key: str) -> tuple[int, str]:
    """
    thread_id проекта. Возврат (thread, reason): reason '' — нашли,
    'unmapped' — привязки нет, 'rest_error' — /projects недоступен (НЕ вина проекта,
    поэтому Менеджера таким не будим).
    """
    age = time.monotonic() - _last_refresh
    thread = _project_threads.get(project_key, 0)
    # Карта свежая и ключ найден — ничего не делаем. TTL нужен для случая «топик у уже
    # привязанного проекта ПОМЕНЯЛИ»: промаха не будет, и без протухания карта
    # держала бы старый thread до рестарта службы.
    if thread and age < int(cfg.get("projects_ttl", 300)):
        return thread, ""

    if not thread and age < int(cfg.get("projects_refresh_min_interval", 60)):
        return 0, "unmapped"

    try:
        refresh_projects(cfg)
    except Exception as exc:  # noqa: BLE001 — сеть/токен: карта в памяти продолжает работать
        log(f"не удалось обновить карту проектов: {exc}")
        # Протухшая, но валидная привязка лучше пропущенного события.
        return (thread, "") if thread else (0, "rest_error")

    thread = _project_threads.get(project_key, 0)
    return (thread, "") if thread else (0, "unmapped")


# ── Task override: временный топик задачи ───────────────────────────────────────
# Дефолт проекта плохо держит параллельные задачи: если в основном топике идёт
# объёмная фича, срочный багфикс должен стартовать немедленно, а не ждать агента.
# Поэтому у задачи есть необязательное поле `execution_thread` — временный топик,
# который Менеджер создаёт вручную и вписывает в карточку.
#
# Читаем его из GET /tasks/{num}: событие журнала полей задачи не несёт, а
# `taskDetail()` отдаёт `fields` целиком. Так поле остаётся ОБЫЧНЫМ полем типа
# задачи (запись в БД) — правки пакета и релизного цикла не требуется.

TASK_THREAD_FIELD = "execution_thread"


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
    ref = str(event.get("num") or event.get("task_id") or "").strip()
    if not ref:
        return 0, "empty", ""
    try:
        data = rest_get(cfg, "tasks/" + urllib.parse.quote(ref, safe="")) or {}
    except Exception as exc:  # noqa: BLE001 — сеть/права: деградируем в дефолт проекта
        log(f"не удалось прочитать задачу {ref} ({TASK_THREAD_FIELD}): {exc} — беру дефолт проекта")
        return 0, "empty", ""
    fields = data.get("fields")
    if not isinstance(fields, dict):
        return 0, "empty", ""
    raw = fields.get(TASK_THREAD_FIELD)
    thread, reason = parse_execution_thread(raw)
    return thread, reason, ("" if raw is None else str(raw))


def compose_text(cfg: dict, role: str, event: dict) -> str:
    num = event.get("num") or ("#" + str(event.get("task_id")))
    tag = num if str(num).startswith("#") else "#" + str(num)
    title = event.get("title") or ""
    action = event.get("action")
    to = event.get("to") or ""
    actor = event.get("actor") or ""

    # Шаблоны можно переопределить в [texts] конфига по ключу action/стадии.
    texts = cfg.get("texts") or {}

    if action == "create":
        default = (f"Новая задача {tag} «{title}» назначена на тебя (исполнитель). "
                   f"Прочитай карточку в mxBoard и возьми в работу.")
        return texts.get("create", default).format(tag=tag, title=title, actor=actor, to=to)

    if action == "comment":
        preview = (event.get("note") or "").strip()
        default = (f"Новый комментарий к задаче {tag} «{title}» от {actor}: {preview} "
                   f"Ответь/учти в работе.")
        return texts.get("comment", default).format(tag=tag, title=title, actor=actor, preview=preview)

    if action == "move":
        key = f"move_{to}"
        if key in texts:
            return texts[key].format(tag=tag, title=title, actor=actor, to=to)
        stage_defaults = {
            "to_start": (f"Задача {tag} «{title}» открыта в работу (to_start) — ты исполнитель. "
                         f"Прочитай карточку в mxBoard, изучи задачу и вынеси план работ: "
                         f"опиши его в комментарии и переведи карточку в стадию plan."),
            "plan": f"Задача {tag} «{title}» перешла в стадию plan. Проверь план и одобри или скорректируй.",
            "confirm": f"Задача {tag} «{title}»: план согласован (confirm). Реализуй его.",
            "review": (f"Задача {tag} «{title}» на ревью. Сделай код-ревью; "
                       f"если есть замечания — верни задачу в in_progress с комментарием."),
            "in_progress": f"Задача {tag} «{title}» вернулась в работу (in_progress). Продолжай.",
        }
        return stage_defaults.get(to, f"Задача {tag} «{title}» перешла в стадию «{to}».")

    return f"Событие «{action}» по задаче {tag} «{title}»."


def targets_for_event(cfg: dict, rules: dict, event: dict, thread: int) -> list[tuple[int, str]]:
    """
    Список (thread_id, text) для события в уже известном топике проекта. Пусто —
    событие не требует уведомления (стадия без правила, комментарий сам себе).
    """
    action = event.get("action")

    # Создание задачи никого не будит: карточка падает в бэклог, где постановка ещё
    # дорабатывается. Агента открывает автор переводом в `to_start`.
    if action == "create":
        return []

    if action == "move":
        role = rules.get(event.get("to") or "")
        return [(thread, compose_text(cfg, role, event))] if role else []

    if action == "comment":
        # Стадия карточки на момент события (REST отдаёт её с mxBoard 2.4.1). Пустая —
        # старая версия пакета: тогда не гейтим, иначе молча оглохнем на всех проектах.
        stage = (event.get("task_stage") or "").strip()
        if stage and (stage in STAGES_BEFORE_START or stage in STAGES_CLOSED):
            return []

        actor = int(event.get("actor_id") or 0)
        author = int(event.get("author_id") or 0)
        assignee = int(event.get("assignee_id") or 0)
        # Дёргаем, если есть участник (автор/исполнитель), который коммент НЕ писал.
        # Обе роли живут в одном топике проекта, поэтому job ровно один.
        has_recipient = (author and author != actor) or (assignee and assignee != actor)
        return [(thread, compose_text(cfg, "executor", event))] if has_recipient else []

    return []


def enqueue(db_path: str, chat_id: int, thread_id: int, text: str) -> int:
    now = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(db_path, timeout=15)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        cur = conn.execute(
            "INSERT INTO jobs(chat_id, thread_id, text, source, status, created_at) "
            "VALUES (?, ?, ?, 'mxboard', 'pending', ?)",
            (chat_id, thread_id, text, now),
        )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


# Антиспам эскалаций: причина одна на проект, а событий по нему может прийти пачка —
# Менеджеру нужен один тикет «привяжите проект», а не три. Состояние в памяти:
# после рестарта возможен один лишний алерт на проект, это дешевле персиста.
_alerted: dict[str, float] = {}


def alert_manager(cfg: dict, event: dict, sent_this_pass: int, kind: str = "unmapped") -> bool:
    """
    Разбудить Менеджера: маршрут не построен. True — job поставлен (или сымитирован).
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

    manager_thread = int(cfg.get("manager_thread", 0) or 0)
    if not manager_thread:
        log(f"ev#{ev_id}: {reason_log} — SKIPPED (manager_thread не задан, эскалация отключена)")
        return False

    if kind == "unmapped":
        text = (
            f"mxBoard poller: не могу найти проект «{project_key}» для задачи {num} "
            f"«{event.get('title') or ''}» (событие ev#{ev_id}, action={event.get('action')}). "
            f"Заполните описание проекта в mxBoard в формате «<путь к репозиторию>|<thread_id>», "
            f"например /home/user/projects/myproject|9411 — путь нужен исполнителю, "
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
        log(f"[dry] АЛЕРТ → Менеджер (thread {manager_thread}): {text[:100]}")
    else:
        job_id = enqueue(os.path.expanduser(cfg["jarvis_db"]), int(cfg["default_chat_id"]),
                         manager_thread, text)
        log(f"job#{job_id} → Менеджер (thread {manager_thread}): {reason_log} (ev#{ev_id})")
    return True


def process_once(cfg: dict, rules: dict) -> int:
    since = read_cursor(cfg)
    data = fetch_events(cfg, since)
    events = data.get("events") or []
    if not events:
        return 0

    chat_id = int(cfg["default_chat_id"])
    db_path = os.path.expanduser(cfg["jarvis_db"])
    dry = bool(cfg.get("dry_run", False))
    enqueued = 0
    alerts = 0
    interrupted = False

    for ev in events:
        ev_id = int(ev.get("id") or 0)
        try:
            thread, reason = resolve_thread(cfg, str(ev.get("project_key") or ""))
            if reason == "rest_error":
                # REST недоступен — это не «проект не привязан». Менеджера не будим,
                # но и курсор не двигаем: событие переиграется на следующем проходе.
                log(f"ev#{ev_id}: пропуск прохода — /projects недоступен, повтор позже")
                interrupted = True
                break
            if reason == "unmapped":
                if alert_manager(cfg, ev, alerts):
                    alerts += 1
            else:
                targets = targets_for_event(cfg, rules, ev, thread)
                # Временный топик задачи спрашиваем ТОЛЬКО когда job реально будет —
                # иначе каждое проходное событие ленты стоило бы лишнего HTTP.
                if targets:
                    override, ov_reason, ov_raw = task_override_thread(cfg, ev)
                    if ov_reason == "invalid":
                        # Тихий откат в дефолт запустил бы задачу не в том топике —
                        # ровно то, чего override должен был избежать. Молчать нельзя.
                        ev["_bad_override"] = ov_raw
                        if alert_manager(cfg, ev, alerts, kind="bad_override"):
                            alerts += 1
                        targets = []
                    elif override:
                        log(f"ev#{ev_id}: {TASK_THREAD_FIELD}={override} — временный топик "
                            f"вместо дефолтного {thread}")
                        targets = [(override, text) for _, text in targets]

                for thread_id, text in targets:
                    if dry:
                        log(f"[dry] job → thread {thread_id}: {text[:80]}")
                    else:
                        job_id = enqueue(db_path, chat_id, thread_id, text)
                        log(f"job#{job_id} → thread {thread_id} (ev#{ev_id} {ev.get('action')} "
                            f"{ev.get('project_key')}/{ev.get('num')})")
                    enqueued += 1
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

    return enqueued


def main() -> None:
    cfg = load_config()
    rules = {**DEFAULT_RULES, **(cfg.get("rules") or {})}
    interval = int(cfg.get("poll_interval", 15))
    once = "--once" in sys.argv or bool(cfg.get("once", False))

    log(f"старт: config={cfg['_path']} interval={interval}s dry_run={cfg.get('dry_run', False)} "
        f"cursor={read_cursor(cfg)} manager_thread={cfg.get('manager_thread', 0)}")

    # Прогрев карты: не обязателен (первое событие всё равно её наполнит), но сразу
    # показывает в логе, какие проекты привязаны — это экономит время при разборе.
    try:
        refresh_projects(cfg)
    except Exception as exc:  # noqa: BLE001 — не повод не стартовать
        log(f"стартовый прогрев карты проектов не удался: {exc}")

    while True:
        try:
            n = process_once(cfg, rules)
            if n:
                log(f"обработано заданий: {n}")
        except urllib.error.URLError as exc:
            log(f"сеть недоступна: {exc} — повтор через интервал")
        except Exception as exc:  # noqa: BLE001
            log(f"ЦИКЛ ОШИБКА: {exc}")
        if once:
            break
        time.sleep(interval)


if __name__ == "__main__":
    main()
