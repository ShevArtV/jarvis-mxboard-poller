#!/usr/bin/env python3
"""
Юнит-проверки маршрутизации поллера. Запуск: python3 tests/test_routing.py

Без сети и БД: REST подменяется на заглушку, enqueue_trigger — на счётчик,
а jarvis_db указывает в несуществующий путь. До боевой БД дотянуться физически
нечем — и это не перестраховка: «сухая» проверка однажды уже создала реальный
запуск (камень из БЗ, 2026-07-20, отсутствовал --config).
"""

import os
import sys
import time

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
    "teamlead_thread": 77,
    "dry_run": True,
    "alert_cooldown": 3600,
    "max_alerts_per_pass": 3,
}

# Стадии проекта приходят из ДАННЫХ доски (флаги is_initial/is_final колонок), а не из
# кода поллера. В тестах имена намеренно НЕ совпадают с боевыми `backlog`/`done`: если
# где-то остался хардкод, эти кейсы его вскроют.
META = {
    "thread": 9411,
    "project_id": 7,
    "start_stage": "inbox",
    "final_stage": "closed",
    "stage_descriptions": {
        "plan": "Сохрани план в файл и покажи оператору краткое резюме.",
        "in_progress": "Действуй по согласованному плану.",
    },
}

# author_id=1 — Менеджер (автор задачи), assignee_id=2 — исполнитель.
MANAGER, EXECUTOR, OUTSIDER = 1, 2, 99


def ev(**kw):
    base = {"id": 1, "action": "move", "to": "whatever", "num": "2607-99",
            "title": "T", "project_key": "mxboard", "task_id": 29,
            "author_id": MANAGER, "assignee_id": EXECUTOR, "actor_id": MANAGER,
            "task_stage": ""}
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
    # Кэш полей живёт на проход поллера; в тестах каждый кейс — свой «проход».
    poller._task_fields_cache.clear()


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


print("\nparse_ignore_flag (игнор ТОЛЬКО на явном «Да» — fail-open):")
check("Да", poller.parse_ignore_flag("Да"), True)
check("да с пробелами", poller.parse_ignore_flag("  да "), True)
check("ДА в верхнем регистре", poller.parse_ignore_flag("ДА"), True)
check("yes", poller.parse_ignore_flag("yes"), True)
check("1", poller.parse_ignore_flag("1"), True)
check("true", poller.parse_ignore_flag("true"), True)
check("bool True из JSON", poller.parse_ignore_flag(True), True)
check("Нет", poller.parse_ignore_flag("Нет"), False)
check("нет в нижнем регистре", poller.parse_ignore_flag("нет"), False)
check("0", poller.parse_ignore_flag("0"), False)
check("None -> работаем", poller.parse_ignore_flag(None), False)
check("пусто -> работаем", poller.parse_ignore_flag(""), False)
check("пробелы -> работаем", poller.parse_ignore_flag("   "), False)
check("мусор -> работаем (fail-open)", poller.parse_ignore_flag("ага, игнорь"), False)
check("список -> работаем", poller.parse_ignore_flag(["Да"]), False)


print("\ntask_ignored:")
stub_rest({"fields": {"poller_ignore": "Да"}})
check("флаг взведён", poller.task_ignored(CFG, ev()), (True, "Да"))

stub_rest({"fields": {"poller_ignore": "Нет"}})
check("флаг снят", poller.task_ignored(CFG, ev()), (False, "Нет"))

stub_rest({"fields": {"execution_thread": "9411"}})
check("поля ещё нет в типе задачи", poller.task_ignored(CFG, ev()), (False, ""))

stub_rest(raises=RuntimeError("REST tasks error: 500"))
check("REST упал -> не глушим", poller.task_ignored(CFG, ev()), (False, ""))


print("\ntask_fields (кэш на проход: одна карточка — один HTTP):")
CALLS = []


def counting_rest(cfg, path, **params):
    CALLS.append(path)
    return {"fields": {"poller_ignore": "Нет", "execution_thread": "9411"}}


poller.rest_get = counting_rest
poller._task_fields_cache.clear()
poller.task_ignored(CFG, ev())
poller.task_override_thread(CFG, ev(id=2, action="comment"))
check("флаг и override по одной задаче — один запрос", CALLS, ["tasks/2607-99"])
poller.task_ignored(CFG, ev(num="2607-100", task_id=30))
check("другая задача — свой запрос", len(CALLS), 2)


print("\nparse_stage_flags (ключи стадий — из данных доски):")
COLUMNS = [
    {"key": "inbox", "is_initial": True, "is_final": False},
    {"key": "whatever", "is_initial": False, "is_final": False},
    {"key": "closed", "is_initial": False, "is_final": True},
]
check("флаги колонок", poller.parse_stage_flags(COLUMNS), ("inbox", "closed"))
check("флагов нет -> пусто",
      poller.parse_stage_flags([{"key": "a"}, {"key": "b"}]), ("", ""))
check("колонок нет -> пусто", poller.parse_stage_flags([]), ("", ""))
check("колонка без ключа игнорируется",
      poller.parse_stage_flags([{"key": "", "is_initial": True}, {"key": "s", "is_initial": True}]),
      ("s", ""))
check("описания стадий",
      poller.parse_stage_descriptions([
          {"key": "plan", "description": "План"},
          {"key": "review", "description": ""},
          {"key": "", "description": "без ключа"},
      ]),
      {"plan": "План"})


print("\nproject_stages (доска -> конфиг -> не гейтим):")
stub_rest([{"key": "inbox", "is_initial": True}, {"key": "closed", "is_final": True}])
check("доска задаёт стадии", poller.project_stages(CFG, 7, "mxboard"), ("inbox", "closed"))

stub_rest([{"key": "a"}, {"key": "b"}])
check("доска молчит -> конфиг",
      poller.project_stages({**CFG, "start_stage": "cfg_start", "final_stage": "cfg_final"},
                            7, "mxboard"),
      ("cfg_start", "cfg_final"))

stub_rest([{"key": "a"}, {"key": "b"}])
check("ни доски, ни конфига -> гейт выключен",
      poller.project_stages(CFG, 7, "mxboard"), ("", ""))

stub_rest(raises=RuntimeError("REST columns error: 403"))
check("REST колонок упал -> конфиг",
      poller.project_stages({**CFG, "start_stage": "cfg_start", "final_stage": "cfg_final"},
                            7, "mxboard"),
      ("cfg_start", "cfg_final"))


print("\ntargets_for_event (routing по actor_id):")


def targets(**kw):
    # У события `comment` колонки пусты: mxBoard пишет его как log(..., 'comment', '', '')
    # (TaskService.php:301), а стадия карточки приезжает отдельным полем task_stage.
    # Фикстура обязана это повторять, иначе тест доказывает не то, что происходит.
    if kw.get("action") == "comment":
        kw.setdefault("to", "")
    return poller.targets_for_event(CFG, ev(**kw), META)


check("executor prompt требует комментарий в карточке",
      "после завершения текущего хода" in poller.compose_text(CFG, "executor", ev()).lower(),
      True)
check("manager prompt не получает executor-инструкцию",
      "после завершения текущего хода" in poller.compose_text(CFG, "manager", ev()).lower(),
      False)
check("prompt стадии подмешивается адресату",
      "Сохрани план в файл" in poller.compose_text(
          CFG, "manager", ev(action="move", to="plan", actor_id=EXECUTOR), META),
      True)
check("prompt стадии заменяет общий executor fallback",
      "после завершения текущего хода" in poller.compose_text(
          CFG, "executor", ev(action="move", to="in_progress", actor_id=MANAGER), META).lower(),
      False)

# AC 1-3: события, которые не создают trigger.
check("create не будит", targets(action="create"), [])
check("move в начальную стадию не будит", targets(action="move", to="inbox"), [])
check("move в финальную стадию не будит", targets(action="move", to="closed"), [])
check("comment в начальной стадии не будит",
      targets(action="comment", task_stage="inbox"), [])
check("comment в финальной стадии не будит",
      targets(action="comment", task_stage="closed"), [])
check("неизвестное действие не будит", targets(action="assign"), [])

# AC 4-7: handoff по автору действия.
check("move Менеджера -> исполнитель в топик проекта",
      targets(action="move", actor_id=MANAGER), [(9411, poller.compose_text(
          CFG, "executor", ev(action="move", actor_id=MANAGER), META), "executor")])
check("move исполнителя -> Тимлид в teamlead_thread",
      [(t, r) for t, _, r in targets(action="move", actor_id=EXECUTOR)],
      [(77, "manager")])
check("comment Менеджера -> исполнитель в топик проекта",
      [(t, r) for t, _, r in targets(action="comment", task_stage="whatever", actor_id=MANAGER)],
      [(9411, "executor")])
check("comment исполнителя -> Тимлид в teamlead_thread",
      [(t, r) for t, _, r in targets(action="comment", task_stage="whatever", actor_id=EXECUTOR)],
      [(77, "manager")])

# AC 8: имена промежуточных стадий не участвуют в routing.
for stage in ("to_start", "plan", "confirm", "review", "in_progress", "cancel", "выдуманная"):
    check(f"промежуточная «{stage}» будит второго участника",
          [(t, r) for t, _, r in targets(action="move", to=stage, actor_id=EXECUTOR)],
          [(77, "manager")])

# Вырожденные конфигурации участников.
check("задача сама на себя не будит",
      targets(author_id=5, assignee_id=5, actor_id=5), [])
check("без исполнителя не будит", targets(assignee_id=0), [])
check("сторонний actor будит исполнителя",
      [(t, r) for t, _, r in targets(actor_id=OUTSIDER)], [(9411, "executor")])
check("teamlead_thread=0 + manager_thread fallback -> будим старый manager_thread",
      [(t, r) for t, _, r in poller.targets_for_event(
          {**CFG, "teamlead_thread": 0}, ev(actor_id=EXECUTOR), META)],
      [(42, "manager")])
check("teamlead_thread=0 и manager_thread=0 -> Тимлида будить некуда",
      poller.targets_for_event(
          {**CFG, "teamlead_thread": 0, "manager_thread": 0},
          ev(actor_id=EXECUTOR), META,
      ), [])

# Гейт стадий выключен (доска и конфиг молчат) — будим всё, включая стартовую.
check("без известных стадий гейта нет",
      len(poller.targets_for_event(CFG, ev(to="inbox"),
                                   {**META, "start_stage": "", "final_stage": ""})), 1)
check("comment без стадии будит (старый пакет)",
      len(targets(action="comment", to="", task_stage="")), 1)


print("\nадресация комментария по @упоминанию:")
check("логины из текста", poller.mentioned_logins("привет @ai-agent и @Boss, вот"),
      {"ai-agent", "boss"})
check("хвостовая пунктуация в логин не втягивается",
      poller.mentioned_logins("@ai-agent, @boss."), {"ai-agent", "boss"})
check("без собаки упоминаний нет", poller.mentioned_logins("ai-agent boss"), set())
check("пустой note", poller.mentioned_logins(None), set())


def cmt(**kw):
    # Логины участников приезжают из mxBoard вместе с событием (BoardQuery::events,
    # пакет 3.2.0+). Без них поллер обязан работать по базовому правилу — это ниже.
    kw.setdefault("action", "comment")
    kw.setdefault("to", "")
    kw.setdefault("task_stage", "whatever")
    kw.setdefault("author", "boss")
    kw.setdefault("assignee", "ai-agent")
    return poller.targets_for_event(CFG, ev(**kw), META)


check("@исполнитель от Менеджера -> только исполнитель",
      [(t, r) for t, _, r in cmt(actor_id=MANAGER, note="@ai-agent посмотри ещё раз")],
      [(9411, "executor")])
check("@постановщик от исполнителя -> только Тимлид",
      [(t, r) for t, _, r in cmt(actor_id=EXECUTOR, note="@boss нужен ответ")],
      [(77, "manager")])
check("@оба -> два адресата",
      [(t, r) for t, _, r in cmt(actor_id=OUTSIDER, note="@ai-agent @boss смотрите")],
      [(9411, "executor"), (77, "manager")])
check("регистр логина не важен",
      [(t, r) for t, _, r in cmt(actor_id=MANAGER, note="@AI-Agent го")],
      [(9411, "executor")])
check("комментарий без упоминания не будит никого",
      cmt(actor_id=MANAGER, note="просто мысль вслух"), [])
check("упоминание самого себя не будит",
      cmt(actor_id=EXECUTOR, note="@ai-agent напоминание себе"), [])
check("незнакомый логин -> базовое правило (fail-open)",
      [(t, r) for t, _, r in cmt(actor_id=MANAGER, note="@someone-else глянь")],
      [(9411, "executor")])
check("событие без логинов участников -> базовое правило (старый mxBoard)",
      [(t, r) for t, _, r in poller.targets_for_event(
          CFG, ev(action="comment", to="", task_stage="whatever", actor_id=MANAGER,
                  note="без упоминания"), META)],
      [(9411, "executor")])
check("ignore_mentions переигрывает по базовому правилу",
      [(t, r) for t, _, r in poller.targets_for_event(
          CFG, ev(action="comment", to="", task_stage="whatever", actor_id=MANAGER,
                  author="boss", assignee="ai-agent", note="без упоминания"),
          META, ignore_mentions=True)],
      [(9411, "executor")])
check("move с упоминанием адресуется по базовому правилу, а не по @",
      [(t, r) for t, _, r in poller.targets_for_event(
          CFG, ev(action="move", to="review", actor_id=EXECUTOR,
                  author="boss", assignee="ai-agent", note="@ai-agent"), META)],
      [(77, "manager")])

# Метка для watchdog'а ставится ТОЛЬКО на «никто не упомянут»: при упоминании самого
# себя автор сознательно не звал никого, переигрывать такое через полчаса незачем.
_silent = ev(action="comment", to="", task_stage="whatever", actor_id=MANAGER,
             author="boss", assignee="ai-agent", note="просто мысль")
poller.targets_for_event(CFG, _silent, META)
check("комментарий без упоминания помечен для watchdog",
      _silent.get("_mention_pending"), True)
_self = ev(action="comment", to="", task_stage="whatever", actor_id=EXECUTOR,
           author="boss", assignee="ai-agent", note="@ai-agent себе")
poller.targets_for_event(CFG, _self, META)
check("упоминание самого себя для watchdog не помечается",
      _self.get("_mention_pending"), False)


print("\ncoalesce/debounce (comment+move не даёт повторный trigger):")
check("comment перед move той же задачи/актора схлопывается",
      poller.coalesced_comment_ids([
          ev(id=101, action="comment", actor_id=MANAGER, note="пояснение"),
          ev(id=102, action="move", actor_id=MANAGER, to="to_start"),
      ]),
      {101})
check("comment другого актора не схлопывается",
      poller.coalesced_comment_ids([
          ev(id=103, action="comment", actor_id=MANAGER),
          ev(id=104, action="move", actor_id=EXECUTOR),
      ]),
      set())
check("старый comment перед поздним move не схлопывается",
      poller.coalesced_comment_ids([
          ev(id=105, action="comment", actor_id=MANAGER, createdon=1000),
          ev(id=106, action="move", actor_id=MANAGER, createdon=2000),
      ]),
      set())
check("стартовый ack исполнителя молчит",
      poller.is_start_ack_comment(ev(action="comment", actor_id=EXECUTOR, note="Начала выполнение.")),
      True)
check("свежий comment ждёт debounce-окно",
      poller.should_defer_comment(CFG, ev(action="comment", createdon=int(time.time()) - 5),
                                  now=time.time()),
      True)
check("старый comment не задерживается",
      poller.should_defer_comment(CFG, ev(action="comment", createdon=int(time.time()) - 60),
                                  now=time.time()),
      False)


print("\nresolve_project (возраст карты не зависит от uptime машины):")


def _resolve_with_uptime(uptime, project_key="mxboard", pre_refresh_at=None):
    """resolve_project при заданном time.monotonic(). monotonic — время с ЗАГРУЗКИ,
    поэтому «свежая машина» и «давно не обновляли» — разные вещи, и раньше код их
    путал: на раннере с uptime 30 с карта не строилась вообще."""
    calls = []

    def fake_rest(c, path, **params):
        calls.append(path)
        if path == "projects":
            return [{"id": 7, "key": "mxboard", "description": "/p/mxboard|9411"}]
        if path.endswith("/columns"):
            return [{"key": "inbox", "is_initial": 1}, {"key": "closed", "is_final": 1}]
        raise AssertionError("неожиданный путь " + path)

    real_rest, real_mono = poller.rest_get, poller.time.monotonic
    try:
        poller.rest_get = fake_rest
        poller.time.monotonic = lambda: uptime
        poller._project_meta.clear()
        poller._last_refresh = None
        if pre_refresh_at is not None:
            # Сначала честно строим карту в момент pre_refresh_at (при _last_refresh
            # is None возраст = inf, поэтому построение произойдёт), затем сдвигаем
            # часы на uptime и обнуляем счётчик HTTP — интересны запросы ПОСЛЕ.
            poller.time.monotonic = lambda: pre_refresh_at
            poller.resolve_project(CFG_R, "mxboard")
            poller.time.monotonic = lambda: uptime
            calls.clear()
        meta, reason = poller.resolve_project(CFG_R, project_key)
        return meta.get("thread", 0), reason, calls
    finally:
        poller.rest_get, poller.time.monotonic = real_rest, real_mono


CFG_R = {"projects_ttl": 300, "projects_refresh_min_interval": 60}

# Главный кейс: сервис поднят systemd сразу после boot, событие пришло тут же.
for uptime in (0.4, 30.0, 7248.0):
    got = _resolve_with_uptime(uptime)
    check(f"первый вызов строит карту при uptime {uptime} с", (got[0], got[1]), (9411, ""))

# Предохранитель обязан остаться: незнакомый ключ вскоре после обновления не
# должен порождать запрос — иначе любой мусорный key даёт HTTP на каждое событие.
thread, reason, calls = _resolve_with_uptime(1010.0, "unknown", pre_refresh_at=1000.0)
check("незнакомый ключ через 10 с -> unmapped без HTTP", (thread, reason, calls), (0, "unmapped", []))

thread, reason, calls = _resolve_with_uptime(1100.0, "unknown", pre_refresh_at=1000.0)
check("через 100 с карта перечитывается", (reason, "projects" in calls), ("unmapped", True))

# TTL: найденный ключ в пределах projects_ttl не стоит ни одного запроса.
thread, reason, calls = _resolve_with_uptime(1150.0, "mxboard", pre_refresh_at=1000.0)
check("найденный ключ в пределах TTL -> без HTTP", (thread, reason, calls), (9411, "", []))


print("\nprocess_once (приоритет override -> default -> alert):")
STATE = "/tmp/poller-test-cursor"
real_enqueue_trigger = poller.enqueue_trigger


LAST_ROLES = []  # роли последнего прогона: Jarvis по ним режет ask_user исполнителю
TASK_CALLS = []  # пути GET /tasks/... последнего прогона: следим за лишними HTTP


def run(events, fields_payload, projects_map, cfg_extra=None):
    sent = []
    roles = LAST_ROLES
    roles.clear()
    cfg = {**CFG, "state_file": STATE, "dry_run": False}
    cfg.update(cfg_extra or {})

    TASK_CALLS.clear()

    def fake_rest(c, path, **params):
        if path == "events":
            return {"events": events, "cursor": events[-1]["id"] if events else 0}
        if path == "projects":
            return [{"id": i + 1, "key": k, "description": f"/p/{k}|{v}"}
                    for i, (k, v) in enumerate(projects_map.items())]
        if path.endswith("/columns"):
            return COLUMNS
        if path.startswith("tasks/"):
            TASK_CALLS.append(path)
            if isinstance(fields_payload, Exception):
                raise fields_payload
            return {"fields": fields_payload}
        raise AssertionError("неожиданный путь " + path)

    poller.rest_get = fake_rest
    poller.enqueue_trigger = lambda db, chat, thread, text, source="mxboard", role=None: (
        sent.append((thread, "alert" if "mxBoard poller:" in text else "trigger")) or
        roles.append(role) or 1)
    poller._project_meta.clear()
    poller._last_refresh = None   # «ни разу не строили», а не «в момент boot»
    poller._alerted.clear()
    if os.path.exists(STATE):
        os.remove(STATE)
    if not (cfg_extra or {}).get("_keep_pending") and os.path.exists(poller.pending_path(cfg)):
        os.remove(poller.pending_path(cfg))
    if os.path.exists(poller.close_pending_path(cfg)):
        os.remove(poller.close_pending_path(cfg))
    poller.process_once(cfg)
    return sent


check("пустой override -> дефолт проекта",
      run([ev(id=10)], {"execution_thread": ""}, {"mxboard": 9411}),
      [(9411, "trigger")])

check("валидный override -> временный топик",
      run([ev(id=11)], {"execution_thread": "12345"}, {"mxboard": 9411}),
      [(12345, "trigger")])

check("мусорный override -> алерт, задача НЕ запущена",
      run([ev(id=12)], {"execution_thread": "тред"}, {"mxboard": 9411}),
      [(77, "alert")])

check("comment+move одним актором -> только move-trigger",
      run([
          ev(id=18, action="comment", actor_id=MANAGER, note="запуск"),
          ev(id=19, action="move", actor_id=MANAGER, to="to_start"),
      ], {"execution_thread": ""}, {"mxboard": 9411}),
      [(9411, "trigger")])

check("чистый ack исполнителя -> trigger не нужен",
      run([ev(id=20, action="comment", actor_id=EXECUTOR, note="начал выполнение")],
          {"execution_thread": ""}, {"mxboard": 9411}),
      [])

check("REST задачи упал -> дефолт проекта, не алерт",
      run([ev(id=13)], RuntimeError("boom"), {"mxboard": 9411}),
      [(9411, "trigger")])

check("проект не привязан -> алерт",
      run([ev(id=14)], {"execution_thread": "12345"}, {"other": 1}),
      [(77, "alert")])

check("create: ни trigger, ни запроса задачи",
      run([ev(id=15, action="create")], {"execution_thread": "12345"}, {"mxboard": 9411}),
      [])
check("create: HTTP за полями задачи не делался", TASK_CALLS, [])

check("override при comment тоже работает",
      run([ev(id=16, action="comment", task_stage="whatever")],
          {"execution_thread": "12345"}, {"mxboard": 9411}),
      [(12345, "trigger")])

# AC 7: временный топик заводится под РАБОТУ по задаче. Менеджер ведёт все проекты
# сразу — увести его из своего топика значит потерять его же контекст.
check("manager-trigger идёт в teamlead_thread ВОПРЕКИ валидному override",
      run([ev(id=40, actor_id=EXECUTOR)], {"execution_thread": "12345"}, {"mxboard": 9411}),
      [(77, "trigger")])

check("manager-trigger не трогает мусорный override (алерта нет, trigger есть)",
      run([ev(id=41, actor_id=EXECUTOR)], {"execution_thread": "тред"}, {"mxboard": 9411}),
      [(77, "trigger")])

check("кулдаун: два кривых события одной задачи -> один алерт",
      run([ev(id=17), ev(id=18)], {"execution_thread": "плохо"}, {"mxboard": 9411}),
      [(77, "alert")])

check("потолок алертов за проход",
      # task_id обязан различаться: события одной задачи от одного актора
      # схлопываются в одну побудку (superseded_event_ids).
      len(run([ev(id=20 + i, num=f"2607-{i}", task_id=100 + i) for i in range(5)],
              {"execution_thread": "плохо"}, {"mxboard": 9411},
              {"max_alerts_per_pass": 2})),
      2)

check("teamlead_thread=0 и manager_thread=0 -> ни алерта, ни trigger",
      run([ev(id=30)], {"execution_thread": "плохо"}, {"mxboard": 9411},
          {"teamlead_thread": 0, "manager_thread": 0}),
      [])

# Роль едет в agent_triggers.role: по ней Jarvis отключает ask_user исполнителю,
# работающему по задаче доски (весь диалог — комментариями в карточке).
run([ev(id=50)], {"execution_thread": ""}, {"mxboard": 9411})
check("trigger исполнителю помечен ролью executor", LAST_ROLES, ["executor"])

run([ev(id=51, actor_id=EXECUTOR)], {"execution_thread": ""}, {"mxboard": 9411})
check("trigger Менеджеру помечен ролью manager", LAST_ROLES, ["manager"])

run([ev(id=52)], {"execution_thread": "тред"}, {"mxboard": 9411})
check("алерт Менеджеру помечен ролью manager", LAST_ROLES, ["manager"])


# Флаг задачи: часть задач оператор ведёт сам, поллер по ним молчит целиком.
print("\nprocess_once (poller_ignore):")
check("флаг взведён -> trigger исполнителю не уходит",
      run([ev(id=60)], {"poller_ignore": "Да"}, {"mxboard": 9411}),
      [])

check("флаг взведён -> trigger Менеджеру тоже не уходит",
      run([ev(id=61, actor_id=EXECUTOR)], {"poller_ignore": "Да"}, {"mxboard": 9411}),
      [])

check("флаг взведён -> алерт о непривязанном проекте гасится",
      run([ev(id=62)], {"poller_ignore": "Да"}, {"other": 1}),
      [])

check("флаг взведён -> мусорный override не даёт алерта",
      run([ev(id=63)], {"poller_ignore": "Да", "execution_thread": "тред"}, {"mxboard": 9411}),
      [])

check("«Нет» -> работаем как обычно",
      run([ev(id=64)], {"poller_ignore": "Нет"}, {"mxboard": 9411}),
      [(9411, "trigger")])

check("пустое значение -> работаем как обычно",
      run([ev(id=65)], {"poller_ignore": ""}, {"mxboard": 9411}),
      [(9411, "trigger")])

check("поля нет в типе -> работаем как обычно",
      run([ev(id=66)], {"execution_thread": ""}, {"mxboard": 9411}),
      [(9411, "trigger")])

check("мусор в поле -> работаем как обычно (fail-open)",
      run([ev(id=67)], {"poller_ignore": "может быть"}, {"mxboard": 9411}),
      [(9411, "trigger")])

check("REST задачи упал -> не глушим, идём в дефолт проекта",
      run([ev(id=68)], RuntimeError("boom"), {"mxboard": 9411}),
      [(9411, "trigger")])

check("флаг снят: флаг и override одной задачи — один HTTP за проход",
      (run([ev(id=69, action="comment", task_stage="whatever")],
           {"poller_ignore": "Нет", "execution_thread": "12345"}, {"mxboard": 9411}),
       list(TASK_CALLS)),
      ([(12345, "trigger")], ["tasks/2607-99"]))

print("\nwatchdog по комментарию без @упоминания:")
PCFG = {**CFG, "state_file": STATE}
SILENT = ev(id=200, action="comment", to="", task_stage="whatever", actor_id=MANAGER,
            author="boss", assignee="ai-agent", note="просто мысль")


def with_pending(age, events=(), cfg_extra=None):
    poller.write_pending(PCFG, [{"event": SILENT, "task": poller.event_task_key(SILENT),
                                 "at": time.time() - age}])
    sent = run(list(events), {"poller_ignore": "", "execution_thread": ""},
               {"mxboard": 9411}, {**(cfg_extra or {}), "_keep_pending": True})
    return sent, len(poller.read_pending(PCFG))


check("свежий отложенный комментарий не будит и остаётся в очереди",
      with_pending(60), ([], 1))
check("протухший отложенный комментарий будит по базовому правилу и снимается",
      with_pending(3600), ([(9411, "trigger")], 0))
check("ход по задаче снимает отложенный комментарий",
      with_pending(3600, [ev(id=201, action="move", to="review", actor_id=EXECUTOR)]),
      ([(77, "trigger")], 0))
check("comment_watchdog_seconds=0 выключает watchdog",
      with_pending(3600, cfg_extra={"comment_watchdog_seconds": 0}), ([], 1))

check("e2e: comment без упоминания не создаёт trigger, но попадает в очередь",
      (run([ev(id=210, action="comment", to="", task_stage="whatever", actor_id=MANAGER,
                author="boss", assignee="ai-agent", note="мысль вслух")],
           {"poller_ignore": "", "execution_thread": ""}, {"mxboard": 9411}),
       len(poller.read_pending(PCFG))),
      ([], 1))
check("e2e: comment с @исполнителем создаёт trigger и очередь не растит",
      (run([ev(id=211, action="comment", to="", task_stage="whatever", actor_id=MANAGER,
                author="boss", assignee="ai-agent", note="@ai-agent продолжай")],
           {"poller_ignore": "", "execution_thread": ""}, {"mxboard": 9411}),
       len(poller.read_pending(PCFG))),
      ([(9411, "trigger")], 0))

if os.path.exists(poller.pending_path(PCFG)):
    os.remove(poller.pending_path(PCFG))

poller.enqueue_trigger = real_enqueue_trigger


# --- Экономия контекста: одна побудка на пачку, закрытие сеансов, автозапуск очереди.

print("\nsuperseded_event_ids (пачка одной задачи/актора -> одна побудка):")
check("два move одного актора: остаётся последний",
      poller.superseded_event_ids([ev(id=300), ev(id=301)]),
      {300})
check("два комментария одного актора: остаётся последний",
      poller.superseded_event_ids([ev(id=302, action="comment"), ev(id=303, action="comment")]),
      {302})
check("comment и move не смешиваются (их схлопывает другое правило)",
      poller.superseded_event_ids([ev(id=304, action="comment"), ev(id=305)]),
      set())
check("разные акторы — два разных хода",
      poller.superseded_event_ids([ev(id=306), ev(id=307, actor_id=EXECUTOR)]),
      set())
check("разные задачи не схлопываются",
      poller.superseded_event_ids([ev(id=308, task_id=1), ev(id=309, task_id=2)]),
      set())

print("\nавтозапуск очереди придерживается:")
now = time.time()
check("свежий queue-move придержан",
      poller.should_defer_queue_autostart(
          CFG, ev(id=310, channel="queue", createdon=int(now)), now),
      True)
check("выдержавший задержку queue-move идёт в работу",
      poller.should_defer_queue_autostart(
          CFG, ev(id=311, channel="queue", createdon=int(now) - 60), now),
      False)
check("обычный ход человека не придерживается",
      poller.should_defer_queue_autostart(
          CFG, ev(id=312, channel="ui", createdon=int(now)), now),
      False)
check("queue_start_delay_seconds=0 выключает придержку",
      poller.should_defer_queue_autostart(
          {**CFG, "queue_start_delay_seconds": 0},
          ev(id=313, channel="queue", createdon=int(now)), now),
      False)

print("\nпризнак очереди в тексте побудки:")
check("карточка в очереди -> закрывать без оператора",
      "id 3" in poller.compose_text(CFG, poller.ROLE_MANAGER,
                                    ev(id=320, to="review", queue=3), META),
      True)
check("текст запрещает трогать саму очередь",
      "queue_remove` не вызывать" in poller.compose_text(
          CFG, poller.ROLE_MANAGER, ev(id=323, to="review", queue=3), META),
      True)
check("одиночная карточка -> только по разрешению оператора",
      "Очередь: нет" in poller.compose_text(
          CFG, poller.ROLE_MANAGER, ev(id=321, to="review", queue=0), META),
      True)

print("\nподсказка о чтении карточки:")
check("побудка учит добирать непрочитанное срезом",
      "comments=since:" in poller.compose_text(
          CFG, poller.ROLE_MANAGER, ev(id=322, to="review", queue=0), META),
      True)

print("\nзакрытие карточки закрывает сеансы участников:")
check("переход в финальную стадию опознан",
      poller.is_task_closed(ev(id=330, to="closed"), META), True)
check("промежуточная стадия — не закрытие",
      poller.is_task_closed(ev(id=331, to="review"), META), False)
# 05.09.2026: карточку 2609-41 закрыло событие action=close, а проверка ждала
# только move — сеансы обоих участников остались жить со всей отработанной задачей.
check("action=close опознан как закрытие",
      poller.is_task_closed(ev(id=333, action="close", to="done"), META), True)
check("action=close опознан и без прочитанных колонок проекта",
      poller.is_task_closed(ev(id=334, action="close", to="done"),
                            {**META, "final_stage": ""}), True)
check("закрытая карточка никого не будит",
      poller.targets_for_event(CFG, ev(id=335, action="close", to="done"), META), [])
check("закрытая карточка молчит и с отключённым гейтом стадий",
      poller.targets_for_event(CFG, ev(id=336, action="close", to="done"),
                               {**META, "start_stage": "", "final_stage": ""}), [])
check("comment перед close той же задачи/актора схлопывается",
      poller.coalesced_comment_ids([
          ev(id=337, action="comment", actor_id=MANAGER, note="итог"),
          ev(id=338, action="close", actor_id=MANAGER, to="closed"),
      ]), {337})

_closes = poller.schedule_session_closes(
    {**CFG, "jarvis_db": "/nonexistent/x.db"}, ev(id=332, to="closed"), META)
check("гасим оба сеанса: исполнителя и Тимлида",
      sorted((c["thread"], c["who"]) for c in _closes),
      sorted([(9411, "executor"), (77, "manager")]))

# Живая sqlite: занятость топика и постановка close_requested — единственное, что
# поллер делает с базой бота напрямую.
import sqlite3 as _sq  # noqa: E402

_DB = STATE + ".bot.db"
if os.path.exists(_DB):
    os.remove(_DB)
_conn = _sq.connect(_DB)
_conn.executescript("""
CREATE TABLE sessions (chat_id INTEGER, thread_id INTEGER, last_activity_at TEXT,
                       close_requested TEXT, updated_at TEXT);
CREATE TABLE jobs (chat_id INTEGER, thread_id INTEGER, status TEXT);
CREATE TABLE agent_triggers (chat_id INTEGER, thread_id INTEGER, status TEXT);
INSERT INTO sessions VALUES (-1, 9411, '2026-09-05T10:00:00', NULL, '2026-09-05T10:00:00');
INSERT INTO sessions VALUES (-1, 77, '2026-09-05T10:00:00', NULL, '2026-09-05T10:00:00');
INSERT INTO agent_triggers VALUES (-1, 77, 'in_progress');
""")
_conn.commit()
_conn.close()

check("топик с незакрытым триггером занят", poller.topic_busy(_DB, -1, 77), True)
check("свободный топик не занят", poller.topic_busy(_DB, -1, 9411), False)
check("нет базы -> считаем занятым (не убиваем вслепую)",
      poller.topic_busy("/nonexistent/x.db", -1, 9411), True)

_CCFG = {**CFG, "state_file": STATE, "dry_run": False}
if os.path.exists(poller.close_pending_path(_CCFG)):
    os.remove(poller.close_pending_path(_CCFG))
check("закрыт только свободный топик, занятый ждёт",
      poller.flush_session_closes(_CCFG, -1, _DB, False, [
          {"thread": 9411, "who": "executor", "task": "id:29", "num": "1", "at": time.time()},
          {"thread": 77, "who": "manager", "task": "id:29", "num": "1", "at": time.time()},
      ]),
      1)
check("заявка по занятому топику осталась в очереди",
      [i["thread"] for i in poller.read_close_pending(_CCFG)], [77])

_conn = _sq.connect(_DB)
check("close_requested проставлен исполнителю",
      _conn.execute("SELECT close_requested IS NOT NULL FROM sessions "
                    "WHERE thread_id = 9411").fetchone()[0], 1)
_conn.execute("DELETE FROM agent_triggers")
_conn.commit()
_conn.close()

check("освободившийся топик закрывается следующим проходом",
      poller.flush_session_closes(_CCFG, -1, _DB, False, []), 1)
check("очередь заявок опустела", poller.read_close_pending(_CCFG), [])
check("повторное закрытие уже закрытого сеанса ничего не делает",
      poller.flush_session_closes(_CCFG, -1, _DB, False, [
          {"thread": 77, "who": "manager", "task": "id:29", "num": "1", "at": time.time()},
      ]),
      0)

print("\nавтозапуск очереди ждёт закрытия сеанса, а не таймера:")
_conn = _sq.connect(_DB)
_conn.execute("UPDATE sessions SET last_activity_at = '2026-09-05T11:00:00', "
              "close_requested = NULL WHERE thread_id = 9411")
_conn.commit()
_conn.close()
_now = time.time()
_qev = lambda **kw: ev(action="move", channel="queue", **kw)
check("сеанс исполнителя жив -> побудка ждёт",
      poller.should_defer_queue_autostart(
          CFG, _qev(id=350, createdon=int(_now) - 120), _now,
          db_path=_DB, chat_id=-1, thread_id=9411),
      True)

_conn = _sq.connect(_DB)
_conn.execute("UPDATE sessions SET close_requested = '2026-09-05T11:00:01' "
              "WHERE thread_id = 9411")
_conn.commit()
_conn.close()
check("закрытие только запрошено -> побудка всё ещё ждёт",
      poller.should_defer_queue_autostart(
          CFG, _qev(id=351, createdon=int(_now) - 120), _now,
          db_path=_DB, chat_id=-1, thread_id=9411),
      True)

_conn = _sq.connect(_DB)
_conn.execute("UPDATE sessions SET last_activity_at = NULL, close_requested = NULL "
              "WHERE thread_id = 9411")
_conn.commit()
_conn.close()
check("сеанс закрыт -> побудка идёт, не дожидаясь таймера",
      poller.should_defer_queue_autostart(
          CFG, _qev(id=352, createdon=int(_now)), _now,
          db_path=_DB, chat_id=-1, thread_id=9411),
      False)
check("потолок ожидания истёк -> побудка идёт даже с живым сеансом",
      poller.should_defer_queue_autostart(
          {**CFG, "queue_start_max_wait_seconds": 60},
          _qev(id=353, createdon=int(_now) - 300), _now,
          db_path=_DB, chat_id=-1, thread_id=77),
      False)
check("сеанса в базе нет -> держать нечего",
      poller.should_defer_queue_autostart(
          CFG, _qev(id=354, createdon=int(_now)), _now,
          db_path=_DB, chat_id=-1, thread_id=4242),
      False)
check("топик исполнителя неизвестен -> прежняя задержка по времени",
      poller.should_defer_queue_autostart(
          CFG, _qev(id=355, createdon=int(_now)), _now, db_path=_DB, chat_id=-1),
      True)
check("execution_thread побеждает дефолтный топик проекта",
      poller.executor_thread_for(CFG, ev(id=356), META), 9411)

for _p in (_DB, poller.close_pending_path(_CCFG)):
    if os.path.exists(_p):
        os.remove(_p)

# e2e самого частого хвоста прогона: карточку закрыли, mxBoard тут же двинул
# следующую задачу очереди. Закрытие никого не будит, автозапуск придержан до
# следующего прохода — иначе новая задача стартует в сеансе, который сейчас гасят.
_now = int(time.time())
check("close + автозапуск очереди: ни одной побудки в этом проходе",
      run([ev(id=340, to="closed", createdon=_now),
           ev(id=341, task_id=30, num="2607-98", channel="queue", to="inbox",
              createdon=_now)],
          {"poller_ignore": "", "execution_thread": ""}, {"mxboard": 9411}),
      [])
check("сеансы обоих участников заказаны на закрытие",
      sorted(i["thread"] for i in poller.read_close_pending({**CFG, "state_file": STATE})),
      [77, 9411])
if os.path.exists(poller.close_pending_path({**CFG, "state_file": STATE})):
    os.remove(poller.close_pending_path({**CFG, "state_file": STATE}))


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
