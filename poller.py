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
Роль → thread_id топика берётся из привязки проекта (project → топики). executor и
manager могут указывать на ОДИН thread_id (единый топик проекта, роль в тексте) или
на разные.

Идемпотентность: курсор (id последнего обработанного события журнала) хранится в
state_file и продвигается после каждого события. Один и тот же лог не порождает двух
заданий (кроме краша ровно между enqueue и записью курсора — тогда одно повторное).
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

CONFIG_CANDIDATES = [
    os.environ.get("POLLER_CONFIG"),
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.toml"),
    os.path.expanduser("~/.config/jarvis-mxboard-poller/config.toml"),
]

# Роль, назначаемая по ключу целевой колонки (move) и псевдо-ключу 'create'.
DEFAULT_RULES = {
    "create": "executor",
    "plan": "manager",
    "confirm": "executor",
    "review": "manager",
    "in_progress": "executor",
}


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def load_config() -> dict:
    for path in CONFIG_CANDIDATES:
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


def fetch_events(cfg: dict, since: int) -> dict:
    base = cfg["rest_url"]
    limit = int(cfg.get("batch_limit", 100))
    # ?path= — фолбэк-маршрутизация rest.php (не зависит от PATH_INFO хостинга).
    url = base + "?" + urllib.parse.urlencode({"path": "events", "since": since, "limit": limit})
    req = urllib.request.Request(url, headers={
        "Authorization": "Bearer " + cfg["rest_token"],
        "Accept": "application/json",
    })
    timeout = int(cfg.get("http_timeout", 20))
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    if not body.get("success"):
        raise RuntimeError("REST events error: " + str(body.get("message")))
    return body.get("data") or {"events": [], "cursor": since}


def project_cfg(cfg: dict, project_key: str) -> dict | None:
    return (cfg.get("projects") or {}).get(project_key)


def thread_for_role(pcfg: dict, role: str) -> int:
    # Модель «один топик на проект»: задан общий thread — обе роли идут в него.
    # Модель «два топика»: заданы executor_thread / manager_thread раздельно (приоритетнее).
    specific = int(pcfg.get(f"{role}_thread", 0) or 0)
    if specific:
        return specific
    return int(pcfg.get("thread", 0) or 0)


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
            "plan": f"Задача {tag} «{title}» перешла в стадию plan. Проверь план и одобри или скорректируй.",
            "confirm": f"Задача {tag} «{title}»: план согласован (confirm). Реализуй его.",
            "review": (f"Задача {tag} «{title}» на ревью. Сделай код-ревью; "
                       f"если есть замечания — верни задачу в in_progress с комментарием."),
            "in_progress": f"Задача {tag} «{title}» вернулась в работу (in_progress). Продолжай.",
        }
        return stage_defaults.get(to, f"Задача {tag} «{title}» перешла в стадию «{to}».")

    return f"Событие «{action}» по задаче {tag} «{title}»."


def targets_for_event(cfg: dict, rules: dict, event: dict) -> list[tuple[int, str]]:
    """
    Список (thread_id, text) для события. Пусто — событие не маршрутизируется
    (нет проекта в конфиге, стадия без правила, некому слать).
    """
    pcfg = project_cfg(cfg, event.get("project_key") or "")
    if not pcfg:
        return []

    action = event.get("action")
    out: list[tuple[int, str]] = []

    if action == "create":
        role = rules.get("create")
        thread = thread_for_role(pcfg, role) if role else 0
        if thread:
            out.append((thread, compose_text(cfg, role, event)))
        return out

    if action == "move":
        to = event.get("to") or ""
        role = rules.get(to)
        if not role:
            return []
        thread = thread_for_role(pcfg, role)
        if thread:
            out.append((thread, compose_text(cfg, role, event)))
        return out

    if action == "comment":
        actor = int(event.get("actor_id") or 0)
        author = int(event.get("author_id") or 0)
        assignee = int(event.get("assignee_id") or 0)
        # Получатели = участники, кроме автора коммента. author↔manager, assignee↔executor.
        roles: list[str] = []
        if author and author != actor:
            roles.append("manager")
        if assignee and assignee != actor:
            roles.append("executor")
        seen_threads: set[int] = set()
        for role in roles:
            thread = thread_for_role(pcfg, role)
            if thread and thread not in seen_threads:
                seen_threads.add(thread)
                out.append((thread, compose_text(cfg, role, event)))
        return out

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

    for ev in events:
        ev_id = int(ev.get("id") or 0)
        try:
            for thread_id, text in targets_for_event(cfg, rules, ev):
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
        f"cursor={read_cursor(cfg)}")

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
