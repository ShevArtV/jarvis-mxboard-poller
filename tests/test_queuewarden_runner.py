#!/usr/bin/env python3
"""
Юнит-проверки моста QueueWarden → Jarvis. Запуск: python3 tests/test_queuewarden_runner.py

Без сети и без боевых баз: HTTP к control plane подменяется журналом вызовов, а
`jarvis_db` и состояние моста живут во временном каталоге. Это не перестраховка —
«сухая» проверка поллера однажды уже создала реальный запуск (камень из БЗ, 2026-07-20),
и здесь ставка выше: claim забирает настоящий ран у control plane.

Проверяется ровно то, за что мост отвечает: отчёт уходит один раз и переживает рестарт,
чужой ран не трогается, а ран без канала проваливается с одним алертом.
"""

import os
import shutil
import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import queuewarden_runner as bridge  # noqa: E402

FAILED = []


def check(name, got, want):
    if got == want:
        print(f"  ok   {name}")
    else:
        print(f"  FAIL {name}: got {got!r}, want {want!r}")
        FAILED.append(name)


TMP = tempfile.mkdtemp(prefix="qw-bridge-test-")
JARVIS_DB = os.path.join(TMP, "bot_state.db")
STATE_DB = os.path.join(TMP, "queuewarden_bridge.db")

CFG = {
    "jarvis_db": JARVIS_DB,
    "default_chat_id": -1003826416563,
    "teamlead_thread": 77,
    "alert_cooldown": 3600,
    "queuewarden": {"base_url": "http://stub", "token": "x", "runner_name": "test-bridge",
                    "state_db": STATE_DB, "max_active": 1},
}
RUNNER_ID = "runner-1"

# Журнал обращений к control plane: (метод, путь, тело). Настоящих запросов нет — если
# какой-то путь пойдёт мимо подмены, тест упадёт на попытке открыть http://stub.
CALLS = []
RESPONSES = {}


def fake_request(cfg, method, path, payload=None):
    CALLS.append((method, path, payload))
    value = RESPONSES.get(path)
    if isinstance(value, Exception):
        raise value
    if callable(value):
        return value()
    return value


bridge.request = fake_request


def init_jarvis_db():
    conn = sqlite3.connect(JARVIS_DB)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS agent_triggers (
            id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
            thread_id INTEGER NOT NULL, text TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'external', status TEXT NOT NULL DEFAULT 'pending',
            created_at TEXT NOT NULL, claimed_at TEXT, finished_at TEXT, error TEXT,
            result_message_id INTEGER, role TEXT)"""
    )
    conn.commit()
    conn.close()


def reset():
    """Чистое состояние между сценариями: без этого «отчёт ровно один раз» проверялся бы
    на хвостах предыдущего теста."""
    CALLS.clear()
    RESPONSES.clear()
    bridge._alerted.clear()
    for path in (JARVIS_DB, STATE_DB, STATE_DB + "-wal", STATE_DB + "-shm"):
        if os.path.exists(path):
            os.remove(path)
    init_jarvis_db()
    return bridge.open_state(CFG)


def claimed_run(**over):
    run = {
        "id": "run-1", "taskKey": "QW-1", "title": "Задача", "projectKey": "qw",
        "actorRole": "assignee", "leaseToken": "lease-1", "generation": 3,
        "prompt": "Готовый промпт", "instruction": "Инструкция", "description": "Постановка",
        "stageContract": {"timeoutSeconds": 600},
        "channel": {"role": "assignee", "scope": "project", "ownerId": "p1",
                    "channel": {"id": "c1", "kind": "telegram_topic",
                                "chatId": "-1003826416563", "threadId": "20609", "name": "Топик"}},
    }
    run.update(over)
    return run


def trigger_row(state):
    return state.execute("SELECT * FROM bridge_runs WHERE run_id = 'run-1'").fetchone()


def set_trigger_status(trigger_id, status, error=None):
    conn = sqlite3.connect(JARVIS_DB)
    conn.execute("UPDATE agent_triggers SET status = ?, error = ? WHERE id = ?",
                 (status, error, trigger_id))
    conn.commit()
    conn.close()


def terminal_calls():
    return [(method, path.rsplit("/", 1)[-1], body) for method, path, body in CALLS
            if path.endswith(("/complete", "/fail"))]


print("\nchannel_address:")
check("телеграм-топик разбирается в (chat, thread)",
      bridge.channel_address(claimed_run()), (-1003826416563, 20609))
check("пустой threadId — это General, а не ошибка",
      bridge.channel_address(claimed_run(channel={"role": "assignee", "scope": "project", "ownerId": "p",
                                                  "channel": {"kind": "telegram_topic", "chatId": "-100",
                                                              "threadId": None}})),
      (-100, 0))
check("канал не привязан", bridge.channel_address(claimed_run(channel=None)), None)
check("канал чужого вида не годится",
      bridge.channel_address(claimed_run(channel={"role": "assignee", "scope": "project", "ownerId": "p",
                                                  "channel": {"kind": "email", "chatId": "x"}})),
      None)

print("\nrun_prompt:")
check("промпт control plane берётся дословно", bridge.run_prompt(claimed_run()), "Готовый промпт")
check("пустой промпт — откат на инструкцию и постановку",
      bridge.run_prompt(claimed_run(prompt="")), "Инструкция\n\nПостановка")

print("\nход в топике завершился успехом:")
state = reset()
RESPONSES["/runner/runner-1/claim"] = claimed_run()
check("ран взят", bridge.process_once(CFG, state, RUNNER_ID), 1)
row = trigger_row(state)
check("триггер создан", bool(row["trigger_id"]), True)
check("отчёта пока нет", row["terminal"], None)
trigger = sqlite3.connect(JARVIS_DB).execute("SELECT chat_id, thread_id, text, source, role "
                                             "FROM agent_triggers").fetchone()
check("топик, текст и роль триггера", trigger,
      (-1003826416563, 20609, "Готовый промпт", "queuewarden", "executor"))

# Пока ход идёт, мост только держит lease.
RESPONSES["/runner/runner-1/claim"] = None
bridge.process_once(CFG, state, RUNNER_ID)
check("heartbeat ушёл", any(path.endswith("/heartbeat") for _, path, _ in CALLS), True)
check("отчёта по идущему ходу нет", terminal_calls(), [])

set_trigger_status(row["trigger_id"], "done")
bridge.process_once(CFG, state, RUNNER_ID)
check("после done ушёл ровно один complete",
      [name for _, name, _ in terminal_calls()], ["complete"])
check("complete несёт lease и поколение",
      [(body["leaseToken"], body["generation"]) for _, name, body in terminal_calls()],
      [("lease-1", 3)])

# Следующие такты не должны отчитываться повторно: строка закрыта.
bridge.process_once(CFG, state, RUNNER_ID)
bridge.process_once(CFG, state, RUNNER_ID)
check("повторных отчётов нет", len(terminal_calls()), 1)

print("\nход в топике провалился:")
state = reset()
RESPONSES["/runner/runner-1/claim"] = claimed_run()
bridge.process_once(CFG, state, RUNNER_ID)
set_trigger_status(trigger_row(state)["trigger_id"], "failed", "агент упал")
RESPONSES["/runner/runner-1/claim"] = None
bridge.process_once(CFG, state, RUNNER_ID)
check("ушёл fail", [name for _, name, _ in terminal_calls()], ["fail"])
check("причина названа, а не проглочена",
      "агент упал" in terminal_calls()[0][2]["error"], True)

print("\nрестарт между намерением и отправкой:")
state = reset()
RESPONSES["/runner/runner-1/claim"] = claimed_run()
bridge.process_once(CFG, state, RUNNER_ID)
# Ровно то состояние, в котором процесс умер бы после mark_terminal: намерение записано,
# отправки не было. Строка должна дожить до следующего запуска и отчитаться.
bridge.mark_terminal(state, "run-1", "complete")
CALLS.clear()
state.close()
state = bridge.open_state(CFG)
RESPONSES["/runner/runner-1/claim"] = None
bridge.process_once(CFG, state, RUNNER_ID)
check("после рестарта отчёт дослан", [name for _, name, _ in terminal_calls()], ["complete"])
bridge.process_once(CFG, state, RUNNER_ID)
check("и не задвоился", len(terminal_calls()), 1)

print("\ncontrol plane отвергает отчёт как чужой:")
state = reset()
RESPONSES["/runner/runner-1/claim"] = claimed_run()
bridge.process_once(CFG, state, RUNNER_ID)
set_trigger_status(trigger_row(state)["trigger_id"], "done")
RESPONSES["/runner/runner-1/claim"] = None
RESPONSES["/runner/runner-1/runs/run-1/complete"] = bridge.ControlPlaneError(409, "stale_or_invalid_lease")
bridge.process_once(CFG, state, RUNNER_ID)
check("строка закрыта, а не крутится в бесконечном повторе",
      bool(trigger_row(state)["terminal_sent_at"]), True)
CALLS.clear()
bridge.process_once(CFG, state, RUNNER_ID)
check("повторной попытки нет", terminal_calls(), [])

print("\nlease потерян на heartbeat:")
state = reset()
RESPONSES["/runner/runner-1/claim"] = claimed_run()
bridge.process_once(CFG, state, RUNNER_ID)
RESPONSES["/runner/runner-1/claim"] = None
RESPONSES["/runner/runner-1/runs/run-1/heartbeat"] = bridge.ControlPlaneError(409, "stale_or_invalid_lease")
bridge.process_once(CFG, state, RUNNER_ID)
check("ран снят с ведения", trigger_row(state), None)
# Ключевое: за отобранный ран отвечает уже другой, и писать по нему отчёт нельзя.
check("отчёт по чужому рану не отправлен", terminal_calls(), [])

print("\nдедлайн стадии вышел:")
state = reset()
RESPONSES["/runner/runner-1/claim"] = claimed_run(stageContract={"timeoutSeconds": 600})
bridge.process_once(CFG, state, RUNNER_ID)
state.execute("UPDATE bridge_runs SET deadline_at = ? WHERE run_id = 'run-1'",
              ((datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat(),))
state.commit()
RESPONSES["/runner/runner-1/claim"] = None
bridge.process_once(CFG, state, RUNNER_ID)
check("ушёл fail по таймауту",
      [(name, body["error"]) for _, name, body in terminal_calls()], [("fail", "timeout")])

print("\nканал роли не привязан:")
state = reset()
RESPONSES["/runner/runner-1/claim"] = claimed_run(channel=None)
bridge.process_once(CFG, state, RUNNER_ID)
check("ран провален с названной причиной",
      [(name, body["error"]) for _, name, body in terminal_calls()], [("fail", "channel_unbound")])
alerts = sqlite3.connect(JARVIS_DB).execute(
    "SELECT thread_id, role FROM agent_triggers WHERE source = 'queuewarden'").fetchall()
check("Тимлида позвали один раз и в его топик", alerts, [(77, "manager")])
# Второй такт: та же причина по тому же проекту — тикет нужен один, а не пачка.
RESPONSES["/runner/runner-1/claim"] = claimed_run(id="run-2", channel=None)
bridge.process_once(CFG, state, RUNNER_ID)
repeat = sqlite3.connect(JARVIS_DB).execute(
    "SELECT COUNT(*) FROM agent_triggers WHERE source = 'queuewarden'").fetchone()[0]
check("повторный алерт погашен cooldown'ом", repeat, 1)

print("\nпотолок одновременных ранов:")
state = reset()
RESPONSES["/runner/runner-1/claim"] = claimed_run()
bridge.process_once(CFG, state, RUNNER_ID)
CALLS.clear()
bridge.process_once(CFG, state, RUNNER_ID)
check("при max_active=1 второй claim не запрашивается",
      any(path.endswith("/claim") for _, path, _ in CALLS), False)

state.close()
shutil.rmtree(TMP, ignore_errors=True)
print(f"\n{'ПРОВАЛЕНО: ' + ', '.join(FAILED) if FAILED else 'все проверки пройдены'}")
sys.exit(1 if FAILED else 0)
