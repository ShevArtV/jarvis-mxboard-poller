#!/usr/bin/env python3
"""
Юнит-проверки маршрутизации поллера. Запуск: python3 tests/test_routing.py

Без сети и без БД: REST подменяется на заглушку, enqueue — на счётчик, а
jarvis_db указывает в несуществующий путь. До боевой jobs дотянуться физически
нечем — и это не перестраховка: «сухая» проверка однажды уже создала реальный job
(камень из БЗ, 2026-07-20, отсутствовал --config).
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import poller  # noqa: E402

FAILED = []


def check(name, got, want):
    if got == want:
        print(f"  ok   {name}")
    else:
        print(f"  FAIL {name}: got {got!r}, want {want!r}")
        FAILED.append(name)


CFG = {
    "rest_url": "http://stub",
    "rest_token": "x",
    "jarvis_db": "/nonexistent/must-not-be-touched.db",
    "default_chat_id": -1,
    "manager_thread": 42,
    "dry_run": True,
    "alert_cooldown": 3600,
    "max_alerts_per_pass": 3,
}

RULES = dict(poller.DEFAULT_RULES)


def ev(**kw):
    base = {"id": 1, "action": "move", "to": "to_start", "num": "2607-99",
            "title": "T", "project_key": "mxboard", "task_id": 29,
            "author_id": 1, "assignee_id": 2, "actor_id": 1, "task_stage": ""}
    base.update(kw)
    return base


print("\nparse_execution_thread:")
check("валидное число", poller.parse_execution_thread("9411"), (9411, ""))
check("число с пробелами", poller.parse_execution_thread("  9411 "), (9411, ""))
check("целое из JSON", poller.parse_execution_thread(9411), (9411, ""))
check("None -> empty", poller.parse_execution_thread(None), (0, "empty"))
check("пустая строка -> empty", poller.parse_execution_thread(""), (0, "empty"))
check("пробелы -> empty", poller.parse_execution_thread("   "), (0, "empty"))
check("текст -> invalid", poller.parse_execution_thread("тред 123"), (0, "invalid"))
check("отрицательное -> invalid", poller.parse_execution_thread("-1"), (0, "invalid"))
check("ноль -> invalid", poller.parse_execution_thread("0"), (0, "invalid"))
check("буквы -> invalid", poller.parse_execution_thread("abc"), (0, "invalid"))
check("дробное -> invalid", poller.parse_execution_thread("94.11"), (0, "invalid"))


print("\ntask_override_thread:")
real_rest_get = poller.rest_get


def stub_rest(payload=None, raises=None):
    def _get(cfg, path, **params):
        if raises:
            raise raises
        return payload
    poller.rest_get = _get


stub_rest({"fields": {"execution_thread": "9411"}})
check("override задан", poller.task_override_thread(CFG, ev()), (9411, "", "9411"))

stub_rest({"fields": {"execution_thread": ""}})
check("override пуст", poller.task_override_thread(CFG, ev()), (0, "empty", ""))

stub_rest({"fields": {"goal": "x"}})
check("ключа нет в fields", poller.task_override_thread(CFG, ev()), (0, "empty", ""))

stub_rest({"fields": None})
check("fields не словарь", poller.task_override_thread(CFG, ev()), (0, "empty", ""))

stub_rest({"fields": {"execution_thread": "тред 123"}})
check("мусор -> invalid + raw", poller.task_override_thread(CFG, ev()),
      (0, "invalid", "тред 123"))

stub_rest(raises=RuntimeError("REST tasks error: 404"))
check("REST упал -> дефолт проекта", poller.task_override_thread(CFG, ev()), (0, "empty", ""))

stub_rest({"fields": {"execution_thread": "9411"}})
check("нет num и task_id", poller.task_override_thread(CFG, ev(num="", task_id=0)),
      (0, "empty", ""))


print("\ntargets_for_event (гейт to_start):")
check("create не будит", poller.targets_for_event(CFG, RULES, ev(action="create"), 100), [])
check("move to_start будит",
      len(poller.targets_for_event(CFG, RULES, ev(action="move", to="to_start"), 100)), 1)
check("move backlog не будит",
      poller.targets_for_event(CFG, RULES, ev(action="move", to="backlog"), 100), [])
check("move in_progress не будит",
      poller.targets_for_event(CFG, RULES, ev(action="move", to="in_progress"), 100), [])
check("comment в backlog не будит",
      poller.targets_for_event(CFG, RULES, ev(action="comment", task_stage="backlog"), 100), [])
check("comment в done не будит",
      poller.targets_for_event(CFG, RULES, ev(action="comment", task_stage="done"), 100), [])
check("comment в in_progress будит",
      len(poller.targets_for_event(CFG, RULES, ev(action="comment", task_stage="in_progress"), 100)), 1)
check("comment без стадии будит (старый пакет)",
      len(poller.targets_for_event(CFG, RULES, ev(action="comment", task_stage=""), 100)), 1)
check("comment сам себе не будит",
      poller.targets_for_event(CFG, RULES,
                               ev(action="comment", actor_id=1, author_id=1, assignee_id=0), 100), [])
check("топик в target = переданный дефолт",
      poller.targets_for_event(CFG, RULES, ev(), 777)[0][0], 777)


print("\nprocess_once (приоритет override -> default -> alert):")
STATE = "/tmp/poller-test-cursor"
real_enqueue = poller.enqueue


def run(events, fields_payload, projects_map, cfg_extra=None):
    sent = []
    cfg = {**CFG, "state_file": STATE, "dry_run": False}
    cfg.update(cfg_extra or {})

    def fake_rest(c, path, **params):
        if path == "events":
            return {"events": events, "cursor": events[-1]["id"] if events else 0}
        if path == "projects":
            return [{"key": k, "description": f"/p/{k}|{v}"} for k, v in projects_map.items()]
        if path.startswith("tasks/"):
            if isinstance(fields_payload, Exception):
                raise fields_payload
            return {"fields": fields_payload}
        raise AssertionError("неожиданный путь " + path)

    poller.rest_get = fake_rest
    poller.enqueue = lambda db, chat, thread, text: (
        sent.append((thread, "alert" if "mxBoard poller:" in text else "job")) or 1)
    poller._project_threads.clear()
    poller._last_refresh = 0.0
    poller._alerted.clear()
    if os.path.exists(STATE):
        os.remove(STATE)
    poller.process_once(cfg, RULES)
    return sent


check("пустой override -> дефолт проекта",
      run([ev(id=10)], {"execution_thread": ""}, {"mxboard": 9411}),
      [(9411, "job")])

check("валидный override -> временный топик",
      run([ev(id=11)], {"execution_thread": "12345"}, {"mxboard": 9411}),
      [(12345, "job")])

check("мусорный override -> алерт, задача НЕ запущена",
      run([ev(id=12)], {"execution_thread": "тред"}, {"mxboard": 9411}),
      [(42, "alert")])

check("REST задачи упал -> дефолт проекта, не алерт",
      run([ev(id=13)], RuntimeError("boom"), {"mxboard": 9411}),
      [(9411, "job")])

check("проект не привязан -> алерт",
      run([ev(id=14)], {"execution_thread": "12345"}, {"other": 1}),
      [(42, "alert")])

check("create: ни job, ни запроса задачи",
      run([ev(id=15, action="create")], {"execution_thread": "12345"}, {"mxboard": 9411}),
      [])

check("override при comment тоже работает",
      run([ev(id=16, action="comment", task_stage="in_progress")],
          {"execution_thread": "12345"}, {"mxboard": 9411}),
      [(12345, "job")])

check("кулдаун: два кривых события одной задачи -> один алерт",
      run([ev(id=17), ev(id=18)], {"execution_thread": "плохо"}, {"mxboard": 9411}),
      [(42, "alert")])

check("потолок алертов за проход",
      len(run([ev(id=20 + i, num=f"2607-{i}") for i in range(5)],
              {"execution_thread": "плохо"}, {"mxboard": 9411},
              {"max_alerts_per_pass": 2})),
      2)

check("manager_thread=0 -> ни алерта, ни job",
      run([ev(id=30)], {"execution_thread": "плохо"}, {"mxboard": 9411},
          {"manager_thread": 0}),
      [])

poller.enqueue = real_enqueue


print("\nconfig_candidates (--config):")
real_argv = sys.argv
sys.argv = ["poller.py", "--config", "/tmp/smoke.toml"]
check("--config первым", poller.config_candidates()[0], "/tmp/smoke.toml")
sys.argv = ["poller.py", "--config=/tmp/eq.toml"]
check("--config= первым", poller.config_candidates()[0], "/tmp/eq.toml")
sys.argv = ["poller.py", "--once"]
check("без флага -> None первым", poller.config_candidates()[0], None)
check("боевой config.toml остаётся в списке",
      any(p and p.endswith("jarvis-mxboard-poller/config.toml")
          for p in poller.config_candidates()), True)
sys.argv = real_argv
poller.rest_get = real_rest_get

if os.path.exists(STATE):
    os.remove(STATE)

print(f"\n{'ПРОВАЛЕНО: ' + ', '.join(FAILED) if FAILED else 'все проверки пройдены'}")
sys.exit(1 if FAILED else 0)
