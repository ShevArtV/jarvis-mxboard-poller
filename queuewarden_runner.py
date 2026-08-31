#!/usr/bin/env python3
"""
Мост QueueWarden → интерактивная сессия Jarvis.

Зачем отдельный раннер. У QueueWarden уже есть Go-раннер: он поднимает worktree и
запускает CLI-агента процессом. Интерактивный агент так не запускается — он живёт
сессией в топике Telegram, и «запуском» для него служит пробуждение топика. Поэтому
рядом стоит вот этот тонкий процесс: он забирает ран, кладёт готовый промпт в
`agent_triggers` бота, держит lease, пока топик работает, и ровно один раз отчитывается
о результате.

Чего этот мост НЕ делает — и это главное в его устройстве. Он не считает маршруты
(адрес роли приходит в payload `claim`), не выбирает стадию, не решает, повторять ли
ран, не продлевает попытки и не двигает карточку. Всё это принадлежит control plane
QueueWarden, у которого есть транзакция, fencing и reaper. Мост — исполнительный
механизм: разбудить нужный топик и честно сказать, чем кончилось.

Разведение с Go-раннером — техническое, а не по договорённости: при регистрации мост
объявляет `adapters = ["jarvis"]`, и `claim` физически не отдаёт ему CLI-раны, а
Go-раннеру — интерактивные (миграция 021 в QueueWarden).

Запуск: python3 queuewarden_runner.py [--once] [--config PATH]
Конфиг — общий с поллером доски, секция `[queuewarden]` (см. config.toml.example).
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Общее с поллером берём импортом, а не копией: enqueue_trigger знает про откат на
# INSERT без роли на неперезапущенном боте, а log/service_manager_thread задают формат
# лога и топик эскалаций. Две копии этих знаний разошлись бы на первой же правке.
from poller import (  # noqa: E402
    ROLE_EXECUTOR,
    ROLE_MANAGER,
    enqueue_trigger,
    load_config,
    log,
    service_manager_thread,
)

# Lease в QueueWarden живёт 30 секунд, поэтому такт по умолчанию с запасом: два
# пропущенных heartbeat'а ещё не отдают ран reaper'у.
DEFAULT_TICK_SECONDS = 5
# Дедлайн рана, если стадия его не назвала. Стадия называет почти всегда; это страховка
# от «висящего вечно» рана, а не значение по умолчанию для настройки.
DEFAULT_TIMEOUT_SECONDS = 3600
# Сколько ранов вести одновременно. Единица — не осторожность ради осторожности:
# Jarvis отдаёт топику один триггер за раз, и второй ран ждал бы в его очереди, пока
# тикает СВОЙ дедлайн. Поднимать это значение осмысленно только когда раны заведомо
# уходят в разные топики.
DEFAULT_MAX_ACTIVE = 1

CLI_ADAPTERS_NOT_OURS = "мост объявляет только 'jarvis' — CLI-раны остаются Go-раннеру"


def qw(cfg: dict) -> dict:
    """Секция конфига моста. Отдельная от корня: поллер доски и мост — разные
    интеграции с разными адресами и токенами, и путать их нельзя."""
    section = cfg.get("queuewarden")
    if not isinstance(section, dict):
        sys.exit(
            "В config.toml нет секции [queuewarden]. Скопируйте её из config.toml.example "
            "и заполните base_url/token."
        )
    return section


def bridge_db_path(cfg: dict) -> str:
    raw = qw(cfg).get("state_db") or "~/.local/state/jarvis-mxboard-poller/queuewarden_bridge.db"
    return os.path.expanduser(raw)


def open_state(cfg: dict) -> sqlite3.Connection:
    """
    Своя база, а не таблица в bot_state.db. Причина простая: bot_state.db принадлежит
    Jarvis'у, и лишняя таблица в ней означала бы, что состояние моста переживает или не
    переживает миграции бота по чужому решению. Здесь же лежит ровно одно знание —
    какой ран каким триггером ведётся и был ли по нему отчёт.
    """
    path = bridge_db_path(cfg)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    conn = sqlite3.connect(path, timeout=15)
    # Строки читаются по именам колонок: позиционный доступ пережил бы добавление поля
    # молча и не туда.
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bridge_runs (
            run_id TEXT PRIMARY KEY,
            task_key TEXT NOT NULL,
            runner_id TEXT NOT NULL,
            lease_token TEXT NOT NULL,
            generation INTEGER NOT NULL,
            trigger_id INTEGER,
            chat_id INTEGER,
            thread_id INTEGER,
            claimed_at TEXT NOT NULL,
            deadline_at TEXT,
            -- Намерение отчитаться пишется ДО обращения к control plane, отметка об
            -- отправке — после. Рестарт между ними повторит ровно тот же отчёт, а не
            -- бросит ран на reaper: это и есть «ровно один раз».
            terminal TEXT,
            terminal_error TEXT,
            terminal_sent_at TEXT
        )
        """
    )
    conn.commit()
    return conn


# ── HTTP к control plane ────────────────────────────────────────────────────────────


class ControlPlaneError(RuntimeError):
    """Ответ control plane со статусом >= 300. Код и тело нужны вызывающему: по ним
    отличается «сеть моргнула» от «ран уже не наш»."""

    def __init__(self, status: int, body: str):
        super().__init__(f"control plane {status}: {body[:200]}")
        self.status = status
        self.body = body

    @property
    def stale(self) -> bool:
        """Ран больше не принадлежит нам: другое поколение, просроченный lease либо ран
        уже завершён. Повторять такой запрос бессмысленно — отвечать за ран уже некому."""
        return self.status in (401, 404, 409) or "stale_or_invalid_lease" in self.body


def request(cfg: dict, method: str, path: str, payload: dict | None = None) -> dict | None:
    section = qw(cfg)
    url = str(section["base_url"]).rstrip("/") + path
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("authorization", f"Bearer {section['token']}")
    if data is not None:
        req.add_header("content-type", "application/json")
    timeout = int(section.get("http_timeout", 30))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status == 204:
                return None
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else None
    except urllib.error.HTTPError as exc:
        raise ControlPlaneError(exc.code, exc.read().decode("utf-8", "replace")) from exc


def register(cfg: dict) -> str:
    section = qw(cfg)
    name = section.get("runner_name") or "jarvis-bridge"
    # adapters объявляем явно: без этого control plane считает машину CLI-раннером и
    # прислал бы ран, который здесь некому выполнить.
    out = request(cfg, "POST", "/runner/register", {"name": name, "adapters": ["jarvis"]})
    runner_id = str((out or {}).get("id") or "")
    if not runner_id:
        raise RuntimeError("регистрация не вернула id раннера")
    log(f"зарегистрирован раннер {name} ({runner_id}), adapters=['jarvis'] — {CLI_ADAPTERS_NOT_OURS}")
    return runner_id


def claim(cfg: dict, runner_id: str) -> dict | None:
    return request(cfg, "POST", f"/runner/{runner_id}/claim")


def heartbeat(cfg: dict, runner_id: str, run: sqlite3.Row) -> None:
    request(cfg, "POST", f"/runner/{runner_id}/runs/{run['run_id']}/heartbeat",
            {"leaseToken": run["lease_token"], "generation": run["generation"]})


# ── Разбор payload'а рана ───────────────────────────────────────────────────────────


def channel_address(claimed: dict) -> tuple[int, int] | None:
    """
    Адрес рабочего места роли этого рана. Цепочку «задача → очередь → проект» посчитал
    control plane, здесь только чтение: два места, считающих маршрут, рано или поздно
    посчитали бы по-разному.

    None — работать негде: канал не привязан либо это не телеграм-топик.
    """
    effective = claimed.get("channel")
    if not isinstance(effective, dict):
        return None
    channel = effective.get("channel")
    if not isinstance(channel, dict) or channel.get("kind") != "telegram_topic":
        return None
    try:
        chat_id = int(str(channel.get("chatId") or "").strip())
    except ValueError:
        return None
    raw_thread = channel.get("threadId")
    # thread_id пустой — это General форума, а не ошибка: у канала может не быть топика.
    thread_id = int(str(raw_thread).strip()) if str(raw_thread or "").strip() else 0
    return chat_id, thread_id


def run_prompt(claimed: dict) -> str:
    """Промпт собирает control plane: у моста нет ни полей задачи, ни её переписки.
    Пустой `prompt` — это старый control plane, и тогда работает тот же откат, что у
    Go-раннера: инструкция плюс постановка."""
    prompt = str(claimed.get("prompt") or "").strip()
    if prompt:
        return prompt
    parts = [str(claimed.get("instruction") or "").strip(), str(claimed.get("description") or "").strip()]
    return "\n\n".join(part for part in parts if part)


def run_deadline(claimed: dict) -> datetime:
    contract = claimed.get("stageContract")
    seconds = None
    if isinstance(contract, dict):
        raw = contract.get("timeoutSeconds")
        if isinstance(raw, (int, float)) and raw > 0:
            seconds = int(raw)
    return datetime.now(timezone.utc) + timedelta(seconds=seconds or DEFAULT_TIMEOUT_SECONDS)


# ── Эскалация ───────────────────────────────────────────────────────────────────────

# Антиспам тот же, что у поллера: причина одна на проект, а ранов по нему может прийти
# пачка. Свой словарь, а не общий с alert_manager, потому что и ключи, и текст здесь
# другие — там событие доски, здесь ран control plane. В памяти: после рестарта
# возможен один лишний алерт, это дешевле персиста.
_alerted: dict[str, float] = {}


def alert_teamlead(cfg: dict, key: str, text: str) -> None:
    thread = service_manager_thread(cfg)
    cooldown = int(cfg.get("alert_cooldown", 3600))
    now = time.monotonic()
    if now - _alerted.get(key, -1e9) < cooldown:
        log(f"алерт «{key}» подавлен (cooldown)")
        return
    if not thread:
        log(f"алерт «{key}» некуда слать: teamlead_thread/manager_thread не задан")
        return
    _alerted[key] = now
    if cfg.get("dry_run", False):
        log(f"[dry] АЛЕРТ → Тимлид (thread {thread}): {text[:120]}")
        return
    trigger_id = enqueue_trigger(os.path.expanduser(cfg["jarvis_db"]),
                                 int(cfg["default_chat_id"]), thread, text, source="queuewarden",
                                 role=ROLE_MANAGER)
    log(f"trigger#{trigger_id} → Тимлид (thread {thread}): {key}")


# ── Отчёт о ране ────────────────────────────────────────────────────────────────────


def mark_terminal(state: sqlite3.Connection, run_id: str, terminal: str, error: str | None = None) -> None:
    """Намерение отчитаться. Пишется до сети: если процесс умрёт между этой записью и
    ответом control plane, следующий запуск повторит тот же отчёт."""
    state.execute("UPDATE bridge_runs SET terminal = ?, terminal_error = ? WHERE run_id = ?",
                  (terminal, error, run_id))
    state.commit()


def deliver_terminal(cfg: dict, state: sqlite3.Connection, runner_id: str, run: sqlite3.Row) -> None:
    run_id = run["run_id"]
    if run["terminal"] == "complete":
        path, payload = "complete", {"result": {"triggerId": run["trigger_id"], "channelThreadId": run["thread_id"]}}
    else:
        path, payload = "fail", {"error": run["terminal_error"] or "unknown"}
    body = {"leaseToken": run["lease_token"], "generation": run["generation"], **payload}
    try:
        request(cfg, "POST", f"/runner/{runner_id}/runs/{run_id}/{path}", body)
        log(f"ран {run['task_key']} ({run_id}): {path} отправлен")
    except ControlPlaneError as exc:
        if not exc.stale:
            raise
        # Ран уже не наш: либо отчёт дошёл и это повтор после рестарта, либо lease
        # забрал reaper. В обоих случаях писать по нему больше нечего — строку
        # закрываем, а повтор бы только шумел в журнале рана.
        log(f"ран {run['task_key']} ({run_id}): {path} отвергнут как чужой ({exc.status}) — закрываю строку")
    state.execute("UPDATE bridge_runs SET terminal_sent_at = ? WHERE run_id = ?",
                  (datetime.now(timezone.utc).isoformat(), run_id))
    state.commit()


# ── Такт ────────────────────────────────────────────────────────────────────────────


def trigger_status(cfg: dict, trigger_id: int) -> tuple[str, str | None]:
    """Состояние хода в топике. Читаем bot_state.db напрямую и только на чтение: писать
    в чужую базу мост права не имеет, кроме собственно постановки триггера."""
    conn = sqlite3.connect(os.path.expanduser(cfg["jarvis_db"]), timeout=15)
    try:
        row = conn.execute("SELECT status, error FROM agent_triggers WHERE id = ?",
                           (trigger_id,)).fetchone()
    finally:
        conn.close()
    if not row:
        return "missing", None
    return str(row[0]), (str(row[1]) if row[1] else None)


def advance_run(cfg: dict, state: sqlite3.Connection, runner_id: str, run: sqlite3.Row) -> None:
    """Один ран за один такт: держим lease, смотрим, чем кончился ход в топике."""
    run_id = run["run_id"]
    try:
        heartbeat(cfg, runner_id, run)
    except ControlPlaneError as exc:
        if exc.stale:
            # Lease потерян: ран уже вернули в очередь или отдали другой машине. Отчёт по
            # нему слать нельзя — за него отвечает уже не этот процесс.
            log(f"ран {run['task_key']} ({run_id}): lease потерян ({exc.status}) — снимаю с ведения")
            state.execute("DELETE FROM bridge_runs WHERE run_id = ?", (run_id,))
            state.commit()
            return
        raise

    status, error = trigger_status(cfg, int(run["trigger_id"]))
    if status in ("pending", "in_progress"):
        deadline = datetime.fromisoformat(run["deadline_at"])
        if datetime.now(timezone.utc) >= deadline:
            # Дедлайн стадии вышел, а ход в топике не кончился. Останавливать чужую
            # сессию мост не умеет и не должен: он сообщает о провале, а решение
            # «повторить или эскалировать» принимает control plane.
            log(f"ран {run['task_key']} ({run_id}): дедлайн стадии вышел, ход в топике ещё идёт")
            mark_terminal(state, run_id, "fail", "timeout")
            deliver_terminal(cfg, state, runner_id, state_row(state, run_id))
        return

    if status == "done":
        mark_terminal(state, run_id, "complete")
    elif status == "failed":
        mark_terminal(state, run_id, "fail", f"jarvis_turn_failed: {error or 'без сообщения'}")
    else:
        # Триггера нет в базе бота: его удалили или базу подменили. Ран невыполним, и
        # молчать о нём хуже всего — он бы дожил до reaper'а без объяснения.
        mark_terminal(state, run_id, "fail", "jarvis_trigger_missing")
    deliver_terminal(cfg, state, runner_id, state_row(state, run_id))


def state_row(state: sqlite3.Connection, run_id: str) -> sqlite3.Row:
    return state.execute("SELECT * FROM bridge_runs WHERE run_id = ?", (run_id,)).fetchone()


def take_run(cfg: dict, state: sqlite3.Connection, runner_id: str) -> bool:
    """Забрать один ран и разбудить топик. True — ран взят (успешно или с отказом)."""
    claimed = claim(cfg, runner_id)
    if not claimed:
        return False
    run_id = str(claimed["id"])
    task_key = str(claimed.get("taskKey") or run_id)
    lease_token = str(claimed["leaseToken"])
    generation = int(claimed["generation"])

    address = channel_address(claimed)
    if address is None:
        # Канала нет — работать негде. Ран проваливаем сразу и один раз зовём Тимлида:
        # ретраи и эскалацию считает control plane, а мост лишь называет причину.
        log(f"ран {task_key} ({run_id}): канал роли {claimed.get('actorRole')} не привязан")
        state.execute(
            "INSERT OR REPLACE INTO bridge_runs(run_id, task_key, runner_id, lease_token, generation, "
            "claimed_at, terminal, terminal_error) VALUES (?, ?, ?, ?, ?, ?, 'fail', 'channel_unbound')",
            (run_id, task_key, runner_id, lease_token, generation, datetime.now(timezone.utc).isoformat()),
        )
        state.commit()
        deliver_terminal(cfg, state, runner_id, state_row(state, run_id))
        alert_teamlead(
            cfg, f"channel_unbound:{claimed.get('projectKey') or task_key}",
            f"QueueWarden: задаче {task_key} «{claimed.get('title') or ''}» не к кому обратиться — "
            f"для роли «{claimed.get('actorRole')}» не привязан рабочий топик ни на задаче, ни на "
            f"очереди, ни на проекте «{claimed.get('projectKey') or ''}». Ран провален "
            f"(channel_unbound). Привяжите канал через PUT /api/projects/<id>/channels.",
        )
        return True

    chat_id, thread_id = address
    prompt = run_prompt(claimed)
    if cfg.get("dry_run", False):
        # До сюда в dry_run не доходим: claim уже забрал бы ран (см. main). Ветка
        # оставлена ради ручного прогона с подменённым claim в тестах.
        log(f"[dry] ран {task_key} → chat {chat_id} thread {thread_id}: {prompt[:120]}")
        return True

    trigger_id = enqueue_trigger(os.path.expanduser(cfg["jarvis_db"]), chat_id, thread_id, prompt,
                                 source="queuewarden", role=ROLE_EXECUTOR)
    state.execute(
        "INSERT OR REPLACE INTO bridge_runs(run_id, task_key, runner_id, lease_token, generation, "
        "trigger_id, chat_id, thread_id, claimed_at, deadline_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (run_id, task_key, runner_id, lease_token, generation, trigger_id, chat_id, thread_id,
         datetime.now(timezone.utc).isoformat(), run_deadline(claimed).isoformat()),
    )
    state.commit()
    log(f"ран {task_key} ({run_id}) → trigger#{trigger_id}, chat {chat_id} thread {thread_id}, "
        f"роль {claimed.get('actorRole')}")
    return True


def process_once(cfg: dict, state: sqlite3.Connection, runner_id: str) -> int:
    """
    Порядок внутри такта не случаен. Сначала досылаем отчёты, застрявшие между записью
    намерения и ответом сервера, — иначе рестарт в этой точке оставил бы ран висеть до
    reaper'а. Потом ведём взятые раны. И только затем берём новый: свободное место
    считается по тому, что осталось после первых двух шагов.
    """
    pending = state.execute(
        "SELECT * FROM bridge_runs WHERE terminal IS NOT NULL AND terminal_sent_at IS NULL"
    ).fetchall()
    for run in pending:
        log(f"ран {run['task_key']} ({run['run_id']}): досылаю незавершённый отчёт {run['terminal']}")
        deliver_terminal(cfg, state, runner_id, run)

    active = state.execute(
        "SELECT * FROM bridge_runs WHERE terminal IS NULL ORDER BY claimed_at"
    ).fetchall()
    for run in active:
        advance_run(cfg, state, runner_id, run)

    # Закрытые строки не нужны для работы, но нужны для разбора: держим сутки.
    state.execute("DELETE FROM bridge_runs WHERE terminal_sent_at IS NOT NULL AND terminal_sent_at < ?",
                  ((datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),))
    state.commit()

    busy = state.execute("SELECT COUNT(*) FROM bridge_runs WHERE terminal IS NULL").fetchone()[0]
    max_active = int(qw(cfg).get("max_active", DEFAULT_MAX_ACTIVE))
    taken = 0
    while busy + taken < max_active:
        if not take_run(cfg, state, runner_id):
            break
        taken += 1
    return taken


def main() -> None:
    cfg = load_config()
    section = qw(cfg)
    tick = int(section.get("tick_seconds", DEFAULT_TICK_SECONDS))
    once = "--once" in sys.argv or bool(section.get("once", False))
    state = open_state(cfg)

    log(f"старт моста: config={cfg['_path']} base_url={section.get('base_url')} "
        f"state_db={bridge_db_path(cfg)} tick={tick}s max_active={section.get('max_active', DEFAULT_MAX_ACTIVE)} "
        f"dry_run={cfg.get('dry_run', False)}")

    runner_id = register(cfg)
    if cfg.get("dry_run", False):
        # Claim — точка невозврата: он забирает ран у control plane и выдаёт lease. В
        # «сухом» режиме мост доходит только до регистрации, проверяя адрес и токен.
        log("dry_run=true: регистрация прошла, claim не вызываю — он забрал бы настоящий ран")
        return

    while True:
        try:
            taken = process_once(cfg, state, runner_id)
            if taken:
                log(f"взято ранов: {taken}")
        except urllib.error.URLError as exc:
            log(f"сеть недоступна: {exc} — повтор через такт")
        except ControlPlaneError as exc:
            log(f"control plane ответил ошибкой: {exc}")
        except Exception as exc:  # noqa: BLE001 — цикл не должен падать из-за одного рана
            log(f"ЦИКЛ ОШИБКА: {exc}")
        if once:
            break
        time.sleep(tick)


if __name__ == "__main__":
    main()
