# Pre-live hardening и validation для Bybit ETHUSDT BO перед supervised micro

## 0. Цель этапа

Подготовить текущий Rust-проект `bybit_ethusdt_paper_trade` к безопасному переходу из mock в real-order demo trading, а затем в supervised live micro, без смены архитектуры стратегии и без premature productionization.

Результат этапа:
- стратегия работает в `bybit_demo`;
- `order path`, `account path` и `journal` подтверждены на реальных demo-ордерах;
- есть safe behavior на rate limit / poll failures / stale data / exit failure;
- есть минимальный набор health/diagnostics;
- есть протокол supervised rollout;
- есть четкие go / no-go критерии перед live micro.

## 1. Scope

### 1.1 Входит в этап
- доработка runtime/example;
- доработка Bybit execution adapter;
- observability/health;
- failure handling;
- demo validation;
- supervised soak on demo;
- readiness package для micro live.

### 1.2 Не входит
- полная production migration на private websocket execution;
- многоинструментный runtime;
- портфельная оркестрация;
- auto-recovery всех возможных mid-position restart cases до production-grade уровня.

## 2. Исходное состояние

### 2.1 Что уже есть
- mock execution;
- paper journal `jsonl`;
- bootstrap history;
- session-based breakout strategy;
- REST polling public bars;
- REST polling account/order/trade state;
- `systemd` deployment на VPS.

### 2.2 Что надо закрыть обязательно
- demo execution mode;
- safe exit handling;
- rate-limit handling;
- stale market data handling;
- restart/flat-account operational policy;
- test matrix;
- audit artifacts.

## 3. Нормативная модель runtime protection (authoritative)

Во всех этапах проекта authoritative runtime protection state задается только через `ProtectionState(active_reasons, effective_policy, primary_reason)`. Любые bool/строковые флаги (`close_only`, `execution_degraded`, `trading_blocked_reason`) являются производными view-полями для health/logging и не могут использоваться как независимые источники истины.

### 3.1 Источник истины

```text
ProtectionState {
  active_reasons: Set<ProtectionReason>,
  effective_policy: EffectiveTradingPolicy,
  primary_reason: Option<ProtectionReason>,
}
```

### 3.2 Канонические политики
- `ALLOW_ALL`
- `NO_NEW_ENTRIES`
- `CLOSE_ONLY`
- `MANUAL_INTERVENTION_REQUIRED`

Порядок строгости:
`ALLOW_ALL < NO_NEW_ENTRIES < CLOSE_ONLY < MANUAL_INTERVENTION_REQUIRED`.

`effective_policy` вычисляется как максимальная строгость по всем `active_reasons`.

### 3.3 Канонические причины
- `MARKET_DATA_STALE`
- `MARKET_DATA_GAP`
- `RATE_LIMIT_BACKOFF`
- `EXECUTION_DEGRADED`
- `EXIT_RETRY_IN_PROGRESS`
- `EXIT_RETRY_EXHAUSTED`
- `STARTUP_NOT_FLAT`
- `STATE_FILE_CORRUPT`
- `CONFIG_INVALID`
- `OPERATOR_FORCED_CLOSE_ONLY`
- `OPERATOR_FORCED_BLOCK`

### 3.4 Derived fields
- `close_only = (effective_policy >= CLOSE_ONLY)`;
- `execution_degraded = true`, если активна хотя бы одна execution-related причина;
- вместо `trading_blocked_reason` использовать `primary_reason` + `active_reasons`.

### 3.5 Нормативные маппинги
- `MARKET_DATA_STALE -> NO_NEW_ENTRIES`
- `MARKET_DATA_GAP` при открытой позиции -> `CLOSE_ONLY`
- `RATE_LIMIT_BACKOFF -> NO_NEW_ENTRIES`
- `EXECUTION_DEGRADED -> CLOSE_ONLY`
- `EXIT_RETRY_IN_PROGRESS -> CLOSE_ONLY`
- `EXIT_RETRY_EXHAUSTED -> MANUAL_INTERVENTION_REQUIRED`
- `STARTUP_NOT_FLAT -> MANUAL_INTERVENTION_REQUIRED`
- `STATE_FILE_CORRUPT -> MANUAL_INTERVENTION_REQUIRED`
- `OPERATOR_FORCED_CLOSE_ONLY -> CLOSE_ONLY`
- `OPERATOR_FORCED_BLOCK -> MANUAL_INTERVENTION_REQUIRED`

### 3.6 Правило выбора primary_reason
- `primary_reason` выбирается по максимальной severity (строгости соответствующей политики);
- при равной severity выбирается наиболее недавно активированная причина.

### 3.7 Acceptance
- во всех местах runtime/strategy/health используется одна модель `ProtectionState` без локальной reinterpretation.

## 4. Startup semantics (authoritative)

Startup semantics задаются не набором независимых флагов, а одним `StartupProfile`; для demo soak и supervised live micro обязательный профиль — `PreliveBlockIfNotFlat`.

### 4.1 Профили

```text
StartupProfile =
  StrictFlatFailFast
  PreliveBlockIfNotFlat
  DevAdoptObserve
```

### 4.2 Семантика профилей

#### StrictFlatFailFast
Для CI/local strict smoke:
- если есть открытая позиция -> startup fail;
- если есть активные ордера -> startup fail;
- если state mismatch -> startup fail.

#### PreliveBlockIfNotFlat
Default для demo soak и supervised live micro:
- если есть открытая позиция или активные ордера:
  - сервис поднимается;
  - пишет snapshot;
  - выставляет `MANUAL_INTERVENTION_REQUIRED`;
  - новые входы запрещены;
  - автоматическая торговля не начинается;
- если account flat -> нормальный старт.

#### DevAdoptObserve
Только для локальной разработки / controlled experiments:
- допускается подняться с существующей позицией/ордерами;
- adoption разрешен только как observability/debug path;
- профиль запрещен для pre-release/demo soak/live rollout.

### 4.3 Acceptance
- для demo/live используется только `PreliveBlockIfNotFlat`;
- для CI используется `StrictFlatFailFast`.

### 4.4 Текущее состояние реализации (vs §4.2)

На этапе pre-live demo soak в `bybit_ethusdt_paper_trade` значение `StartupProfile` читается из env и попадает в `health_heartbeat_v1`, но **полная семантика `PreliveBlockIfNotFlat` из §4.2** (подняться, snapshot, `MANUAL_INTERVENTION_REQUIRED`, без новых входов — без аварийного завершения процесса) в example **ещё не реализована**.

Отдельно: в `barter-execution` при `account_snapshot` для Bybit вызывается `detect_live_state_conflict()` — при активных ордерах или ненулевой позиции возвращается **ошибка** (fail-fast), а не controlled degraded mode. Поведение адаптера **не эквивалентно** §4.2 и остаётся риском при **restart mid-position** и блокером выравнивания перед supervised live micro, пока не согласованы профиль, адаптер и (после PR3) `runtime_state.json`.

## 5. Session lifecycle source of truth (authoritative)

Session lifecycle dedup/restart correctness подтверждается только относительно persisted `runtime_state.json`; journal используется как audit trail и не является restore source.

### 5.1 Источники данных
- `runtime_state.json` — authoritative state;
- trade journal — append-only audit trail;
- in-memory state — runtime cache.

### 5.2 Минимальные поля state file
- `state_schema_version`
- `strategy_instance_id`
- `symbol`
- `session_id`
- `session_start_utc`
- `session_phase` (`idle | armed | entry_pending | in_position | exit_pending | closed | blocked`)
- `armed_at_utc`
- `entry_side`
- `entry_cid`
- `exit_cid`
- `position_expected`
- `last_confirmed_bar_close_utc`
- `last_bar_fingerprint`
- `config_hash`
- `updated_at_utc`

### 5.3 Идентификатор сессии

```text
session_id = strategy_instance_id + symbol + session_start_utc
```

### 5.4 Правила запуска
- загрузить state file;
- получить account snapshot;
- сверить state file с snapshot;
- при несовпадении не делать "смелое восстановление", перейти в `MANUAL_INTERVENTION_REQUIRED`.

Дополнительно:
- `journal` не используется как restore source;
- `config_hash` должен включать как минимум `BybitEnv` и `StartupProfile`.

### 5.5 Acceptance
- crash/restart во время `armed/open-position` не должен повторно создавать `session_armed`, `entry_signal` или дублирующий `exit_signal`, если `runtime_state.json` уже отражает активную сессию.

## 6. Bybit environment semantics (обязательная норма)

- `bybit_testnet` использует `https://api-testnet.bybit.com`;
- `bybit_demo` использует `https://api-demo.bybit.com` и требует demo-ключи, созданные через Demo Trading от mainnet account; demo — изолированный контур со своим user ID;
- demo private websocket (если подключается позже): `wss://stream-demo.bybit.com`;
- публичный market stream для demo соответствует mainnet public stream: `wss://stream.bybit.com`;
- WS Trade для demo не используется.

Ключ и домен должны совпадать по окружению; при mismatch возможен `retCode=10003`.

Нормативное требование:
- выбор окружения делается только через явный enum `BybitEnv`;
- запрещены неявные URL override;
- запрещен режим "testnet + demo=true вручную";
- demo на testnet не использовать.

Важно:
- не предполагать заранее, что все `retCode` семантически совпадают между demo и live;
- mapping для rate-limit / auth / permission / timing валидируется отдельным `execution probe` на demo.

## 7. Data model уточнения

### 7.1 Fingerprint closed bar

```text
bar_fingerprint = (symbol, interval, bar_start_utc, open, high, low, close, volume)
```

Правила:
- если тот же `bar_start_utc` и тот же fingerprint -> duplicate, ignore;
- если тот же `bar_start_utc`, но другой payload -> mutated bar, raise `MARKET_DATA_GAP`/degraded;
- для WS-режима strategy transitions используют только закрытые свечи (`confirm=true`) как authoritative input.

### 7.2 Health colors

#### Green
- `effective_policy = ALLOW_ALL`;
- `last_market_poll_ok_age_sec <= 2 * poll_interval`;
- `last_account_poll_ok_age_sec <= 2 * account_poll_interval`;
- `confirmed_bar_gap_count = 0`;
- `recent_rate_limit_hits_5m = 0`.

#### Yellow
- `effective_policy = NO_NEW_ENTRIES`, или
- `last_market_poll_ok_age_sec <= 6 * poll_interval`, или
- `confirmed_bar_gap_count = 1`, или
- `recent_rate_limit_hits_5m in [1..3]`.

#### Red
- `effective_policy >= CLOSE_ONLY`, или
- `confirmed_bar_gap_count >= 2`, или
- `last_market_poll_ok_age_sec > 6 * poll_interval`, или
- `EXIT_RETRY_EXHAUSTED`, или
- `STARTUP_NOT_FLAT`, или
- `STATE_FILE_CORRUPT`.

Примечание:
- плановый режим `trading_enabled=false` при отсутствии protective reasons трактуется как операторский режим, а не как инцидент.

## 8. Этапы реализации

### Этап 1 — Введение `bybit_demo` режима

#### Задачи разработки
- добавить execution mode:
  - `mock`
  - `bybit_testnet`
  - `bybit_demo`
  - опционально зарезервировать `bybit_live`;
- для `bybit_demo`:
  - execution base URL = `https://api-demo.bybit.com`;
  - journal label = `bybit_demo`;
  - отдельное имя `systemd` service / env file / journal path;
- вынести URL-адреса в конфиг:
  - `BYBIT_EXECUTION_BASE_URL`
  - `BYBIT_MARKET_BASE_URL`
  - `BYBIT_PUBLIC_WS_URL` (на будущее)
  - `BYBIT_PRIVATE_WS_URL` (на будущее)
- не полагаться на "testnet config + override руками"; использовать явный typed mode.

#### Acceptance criteria
- demo mode запускается без патчей к коду;
- при `ETH_BO_EXECUTION_MODE=bybit_demo` adapter использует `api-demo.bybit.com`;
- journal-файл отделен от `mock/testnet`;
- лог старта печатает:
  - execution mode
  - execution base URL
  - market base URL
  - trading enabled flag.

#### Артефакты
- PR demo-mode;
- `.env.demo.example`;
- обновленный runbook запуска.

### Этап 2 — Hardening data plane

#### Задачи разработки
- убрать hardcode public REST URL из example;
- ввести market data transport config:
  - `rest_polling`
  - `ws_primary_rest_backfill`;
- на этом этапе допустимо оставить REST polling, но transport должен быть конфигурируемым слоем;
- добавить detection:
  - `last_bar_close_time`
  - `last_market_poll_ok`
  - `consecutive_market_poll_errors`
  - `market_data_stale`;
- policy:
  - при N подряд market-data errors: disable new entries;
  - при stale market data > threshold: close-only mode;
  - если позиции нет — stop entering;
  - если позиция есть — не открывать новых действий кроме выхода;
- добавить bar-gap detection:
  - пропуск закрытой 15m свечи;
  - repeated/inconsistent candle fingerprint;
  - unexpected clock skew.

#### Желательное улучшение
- перевести public bars на Bybit public websocket kline:
  - `primary = kline.15.ETHUSDT`
  - использовать только `confirm=true`
  - REST оставить как bootstrap + backfill after disconnect.

#### Acceptance criteria
- в логах и health виден status market data;
- при имитации 3-5 подряд ошибок poller/process не падает;
- стратегия перестает открывать новые позиции при stale market data;
- после восстановления канала стратегия не создает дублированную сессию и не переармливается повторно.

#### Артефакты
- PR data-plane-hardening;
- сценарий теста "market data stale / recover";
- sample logs.

### Этап 3 — Hardening execution plane

#### Задачи разработки
- использовать unified `ProtectionState` вместо ad-hoc флагов;
- переделать `exit_rejected` path:
  - перейти в `close_only=true` (derived);
  - retry exit с bounded backoff;
  - лимит на retries;
  - alert/structured log;
  - при exhaustion -> `MANUAL_INTERVENTION_REQUIRED`;
- для `entry_rejected`:
  - завершать сессию без entry spam;
  - писать reason code и `retCode` отдельно;
  - `10006` классифицировать как rate-limit;
- для account poller хранить отдельно ошибки:
  - `balance`, `order`, `trade`;
  - `last_account_poll_ok`
  - `last_order_refresh_ok`
  - `last_trade_refresh_ok`;
- для order path логировать:
  - `cid`, `side`, `qty`, `price`, `reduce_only`, `mode`, `retCode`, `retMsg`.

#### Acceptance criteria
- `exit_rejected` не оставляет систему в тихом опасном состоянии;
- после ошибки выхода стратегия переходит в close-only/recovery mode;
- журнал и логи позволяют понять точную причину каждой неудачной заявки;
- нет повторного открытия новых entry после execution degradation.

#### Артефакты
- PR execution-hardening;
- негативные тесты по reject/retry;
- incident runbook.

### Этап 4 — Rate-limit control

#### Задачи разработки
- парсинг response headers:
  - `X-Bapi-Limit`
  - `X-Bapi-Limit-Status`
  - `X-Bapi-Limit-Reset-Timestamp`;
- adaptive throttling:
  - если remaining limit ниже порога -> замедлять polling;
  - если получен `10006` -> применять cool-down/backoff;
  - не держать фиксированный poll rate;
- развести частоты:
  - market polling
  - order polling
  - trade polling
  - balance polling;
- добавить jitter;
- вывести в health:
  - recent rate-limit hits
  - current remaining budget (если известен)
  - backoff state.

#### Acceptance criteria
- после серии `10006` процесс не уходит в spam;
- polling сам замедляется;
- recovery после reset происходит автоматически;
- в soak-логе видна контролируемая деградация, не flood warnings.

#### Артефакты
- PR adaptive-rate-limit;
- soak log with induced throttling;
- short note on chosen polling cadence.

### Этап 5 — Startup, restart, recovery semantics

#### Задачи разработки
- использовать `StartupProfile` как единственный selector startup behavior;
- в pre-live режиме:
  - если есть открытая позиция/ордера — не торговать;
  - подняться в blocked/manual, не crash loop;
- startup snapshot report:
  - balances
  - active orders
  - position
  - last known session state
  - reason why trading enabled/disabled;
- при mid-session restart:
  - не создавать новую armed session поверх старой;
  - не выставлять повторный exit без явной проверки позиции;
  - не считать bootstrap replay за новый live signal.

#### Acceptance criteria
- рестарт сервиса на flat account проходит штатно;
- рестарт при non-flat account не приводит к silent trading;
- система поднимается в blocked/manual recovery, а не падает бесконечно.

#### Артефакты
- PR startup-recovery;
- 3 restart test reports.

### Этап 6 — Observability / health / audit trail

#### Задачи разработки
- добавить `/health` или structured periodic heartbeat с полями:
  - `service_state`
  - `execution_mode`
  - `trading_state`
  - `close_only` (derived)
  - `active_session_phase`
  - `has_position`
  - `pending_action`
  - `last_market_poll_ok`
  - `last_account_poll_ok`
  - `last_trade_refresh_ok`
  - `consecutive_market_poll_errors`
  - `consecutive_account_errors`
  - `last_closed_bar_start`
  - `market_data_stale`
  - `recent_rate_limit_hits`
  - `current_backoff_ms`
  - `startup_block_reason`
  - `active_reasons`
  - `effective_policy`
  - `primary_reason`;
- добавить counters:
  - `entry_signals_total`
  - `entry_orders_opened_total`
  - `entry_rejected_total`
  - `exit_orders_opened_total`
  - `exit_rejected_total`
  - `rate_limit_total`
  - `stale_market_events_total`
  - `recovery_mode_entries_total`.

#### Acceptance criteria
- оператор по одному health output понимает, можно ли доверять системе новые entry;
- любой инцидент по логам однозначно классифицируется как market/execution/strategy/config.

#### Артефакты
- PR health-observability;
- sample health output;
- operator cheat sheet.

### Этап 7 — Отдельный execution probe

#### Задача
Сделать отдельный инструмент `bybit_execution_probe.rs`.

#### Функции probe
- проверить auth;
- получить wallet/position/orders;
- выставить маленький passive limit;
- дождаться появления в order snapshot;
- отменить;
- убедиться, что cancel дошел;
- опционально tiny market open + tiny market close на demo.

#### Acceptance criteria
- probe полностью проходит на demo account;
- проверяются create/realtime/cancel/execution/list;
- результат пишется в machine-readable `json` report.

#### Артефакты
- PR execution-probe;
- `probe_report.json`;
- runbook "before every rollout".

### Этап 8 — Тестовый план

#### 8.1 Unit/component tests
Обязательные кейсы:
- parsing `ExecutionMode`;
- demo config selection;
- rate-limit header parser;
- backoff state machine;
- `exit_rejected -> close_only`;
- stale market -> no new entries;
- restart with non-flat account -> blocked mode.

#### 8.2 Тестовый контур по слоям

##### A. PR CI (deterministic only)
Обязательно в CI:
- unit tests;
- component tests;
- config parsing tests;
- protection policy tests;
- startup profile tests;
- mocked HTTP tests;
- replay-based strategy integration tests;
- rate-limit header parser tests.

Не включать в обычный CI:
- живые demo calls;
- multi-hour waiting tests;
- multi-day soak.

##### B. Optional gated smoke
Опционально:
- короткий demo smoke под секретами и отдельным флагом;
- запуск вручную или nightly.

##### C. Pre-release validation
Перед rollout:
- execution probe на живом demo account;
- supervised demo strategy validation;
- multi-day demo soak.

#### 8.3 ReplayIntegration вместо длинного dry-run в CI

Быстрые deterministic tests на записанном наборе закрытых баров:
- `no_trade_day`
- `long_entry_exit`
- `short_entry_exit`
- `ambiguous_bar_skip`
- `stale_after_arm`
- `restart_before_exit`
- `duplicate-bar / mutated-bar case`.

Acceptance:
- CI обязан проверять full arm -> entry -> exit на replay fixture менее чем за 10 секунд wall-clock.

#### 8.4 DemoValidation
- живой demo тест;
- tagged как `manual_demo` / `ignored` / separate pipeline;
- запускается перед pre-release или nightly.

#### 8.5 Soak tests

##### Soak A — Demo probe soak
- длительность: 1 день;
- probe раз в N минут;
- цель: стабильность execution adapter.

##### Soak B — Demo supervised strategy soak
- длительность: 3-5 дней;
- реальная стратегия на demo;
- manual monitoring;
- цель: session lifecycle + journal + recovery.

##### Soak C — Extended demo soak
- длительность: 7 дней;
- только после прохождения B;
- цель: rate-limit stability, restart stability, no duplicate actions.

## 9. Go / No-Go перед supervised live micro

### Go только если
- demo mode внедрен и отделен от testnet;
- execution probe стабильно проходит;
- за soak B/C нет:
  - silent stuck position
  - duplicate entry/exit
  - unhandled `exit_rejected`
  - repeated stale market without trading block;
- journal совпадает с account/trade reality;
- есть manual flat runbook;
- есть health/heartbeat и alerting.

### No-Go если
- хоть раз был `exit_rejected` без automatic safe transition;
- были дублированные входы в одну сессию;
- service restart приводит к неопределенному состоянию;
- `10006` приводит к unstable loop;
- нет отдельного probe path.

## 10. Переход к supervised live micro

Только после успешного demo soak.

### План rollout
- отдельные live keys;
- отдельный live env file;
- отдельный service name;
- минимальный notional;
- 1 инструмент;
- operator online во время торгового окна;
- auto new-entry disable при любой деградации;
- manual flat checklist под рукой.

### Первый live этап
- 1-3 торговых дня;
- только supervised;
- без unattended overnight/weekend behavior;
- обязательный post-trade review каждый день.

## 11. Порядок поставки (итерации PR)

### PR1
- `bybit_demo` mode;
- explicit env selection;
- URL config split;
- startup log;
- health v1;
- execution probe.

### PR2a
- unified protection model;
- `effective_policy`;
- stale market handling;
- `exit_rejected -> close_only/retry`;
- startup profiles skeleton.

### PR2b
- adaptive rate-limit;
- parsing:
  - `X-Bapi-Limit`
  - `X-Bapi-Limit-Status`
  - `X-Bapi-Limit-Reset-Timestamp`;
- health fields/counters for throttling;
- backoff/jitter policy.

### PR3
- persisted session state file;
- restart semantics;
- validation pack;
- soak scripts;
- operator runbook.

## 12. Полевые наблюдения и валидация на поле

### 12.1 Field validation gates (demo / soak)

**Подтверждение demo entry** — только при согласованности минимум трёх источников: structured stdout / `journalctl` (события стратегии и исполнения), append-only `journal.jsonl` (`entry_signal`, `entry_fill`, side/price), Bybit demo UI и/или снимок account/orders на бирже.

**Подтверждение demo exit:** после `exit_fill` в `journal.jsonl` ожидается **flat** account по UI/снимку (нет открытой позиции по инструменту).

**`retCode=10006` (rate limit):** отдельный эпизод на supervised demo не обязан автоматически обнулять Soak B, но до внедрения PR2b (adaptive throttling, заголовки `X-Bapi-Limit`, `X-Bapi-Limit-Status`, `X-Bapi-Limit-Reset-Timestamp`) каждый такой случай фиксируется в soak-отчёте как **release blocker class B** для live micro.

**Контур market data:** пока публичные свечи идут через **REST polling**, успешный Soak B подтверждает связку strategy + execution, но **не закрывает** целевой upgrade на public kline WS с `confirm=true` (см. §2).

Классификация итога сессии (для append-only записи): **PASS-A** (arm → entry → exit → flat, без rejected и дублей), **PASS-B** (штатный retry path к flat), **CONDITIONAL** (flat достигнут, но были деградации data/execution), **FAIL** (не закрылось, manual intervention, рассинхрон journal vs UI).

### 12.2 Полевые наблюдения (append-only)

Формат: дата UTC, окружение, факты из `journal.jsonl` + краткий вывод. Не включать секреты и ключи.

### 2026-04-07 — VPS `bybit_demo`, supervised (нормальная BO-логика, smoke выкл.)

**Контекст:** `ETH_BO_EXECUTION_MODE=bybit_demo`, торговля включена, отдельный systemd unit на VPS; ранее отработал опциональный smoke 06:00 UTC (отдельные события `smoke_*` в том же файле).

**Сессия 15:00 UTC (ETHUSDT BO):**

| Событие (jsonl `event`) | `ts_utc` (примерно) | Комментарий |
|-------------------------|---------------------|-------------|
| `session_armed` | 2026-04-07T15:00:06Z | `open_level=2068.54`, `buy_stop=2079.6290`, `sell_stop=2057.4510` |
| `entry_signal` | 2026-04-07T15:26:08Z | Бар пробоя `bar_start_utc=2026-04-07T15:15:00Z`, `side=buy`, `price=2079.6290` (совпадает с buy_stop) |
| `entry_fill` | 2026-04-07T15:26:13Z | `side=buy`, fill `2079.26` (~5 с после сигнала) |

**Вывод:** полный путь «arm → сигнал на 15m баре после открытия сессии → demo entry fill» на живом demo подтверждён журналом на сервере.

**Follow-up для оператора:** проверить по тому же `journal.jsonl` и UI Bybit demo появление `exit_signal` / `exit_fill` (или открытую позицию), и отсутствие `rejected` / аномальных ретраев в `journalctl` за окно выхода.

