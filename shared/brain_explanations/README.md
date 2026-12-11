# Контракт объяснений Framework

Функциональность opt-in. По умолчанию `[explanations].enabled=false`; без неё модельный вызов не меняет формат и значения payLoad.

Используется существующий `service.id`. Sidecar `explanations.toml` загружается ниже основного config/local override. Часы Core/цен задаёт `[explanations].timezone`, часы источника — `[explanations.source].timezone`. Они должны быть подтверждены, а не выведены из часового пояса MySQL-сессии.

## Источник

Декларация `source` содержит adapter, dataset, id/event/availability/group/value/title fields, timezone, label/field metadata. Поддерживаются `context_events`, `numeric_delta`, `calendar`, `native`. `lookups` гидратируют исходные записи через существующие engine_vlad/brain/super. Идентификаторы SQL проверяются; значения параметризованы. Source callback дополняет данные существующим native-преобразованием, а не собственным текстовым генератором.

Для необратимого преобразования провайдер вызывает `provenance.native_feature` в месте фактического получения признака. Код, контекстное время, версия датасета и исходные записи должны относиться к выполненному расчёту. Нужен реальный availability timestamp; публикация не заменяет получение. JSON-ключ не расшифровывается угадыванием хеша.

`provenance.linear` фиксирует использованные readonly W/M, нормализованные входы и выходы EML; off-path восстановление сверяет рассчитанные значения. Совпадение имени до/после матрицы не является семантической связью.

Observer `ReverseStore.evidence_observer` видит actual prepared records после выполнения native-обучения. Их target labels отделены от последующих price markouts. Большие/неполные документы не превращаются в предположительную семантику.

## Решение

`BrainDecisionEvidence` получает Framework manifest, точный словарь input_id/code и фактические компоненты сумматора. Полный observed sum/L1 сверяется отдельно от отобранного top-N. Нейрон остаётся целым сочетанием. `cacheFields` сохраняет witness рядом с authoritative cache value; `restore` запрещает перенос между rate/model/signal и сохраняет исходную временную отсечку. Исторический INT transport отмечается отдельно.

PHP `sum_php` и Rust opt-in `sum_evidence` передают общий контракт `brain-core-contributions-v1`. Rust import — `BrainDecisionEvidence::computedTrace`; никакой повторной оценки весов внутри адаптера. Primary/canary routing не активируется этим модулем.

## Сохранение и обработка

Явная миграция создаёт `brain_explanation_artifact` и типизированную очередь `brain_signal_explanation`. Outbox-поля существующего trade_history заполняются в исходном INSERT. Worker использует действующие пулы соединений и роль cache_writer. B1 генерирует общие результаты; дети публикуют только собственные witnesses/outbox и читают общий кэш.

Job identity включает pair/day/model/signal/bar, фактическое направление/score и fingerprint отобранных вкладов + provider provenance; AUTO_INCREMENT ноды не используется как общий идентификатор. Claim/complete/retry защищены lease token. Падение между HTTP и commit может повторить inference, но не создать второй сохранённый результат. Неудачные попытки имеют отдельный неизменяемый audit artifact.

Открытие `/explanations/result` разрешено только loopback; endpoint читает сохранённые результаты, не вызывает LLM. Optional cutoff защищает более раннюю локальную ноду от позднейшего общего контекста. SHA результата проверяется PHP renderer; HTML и исходные публикации экранируются.

## Текст и ограничения

Факты, примеры, in-sample markouts, source-population replay и независимая holdout-проверка — отдельные роли. Generic source replay не является native activation predicate. Будущие/незавершённые исходы, недоказанные holdout и weight-as-probability запрещены. Без надёжного native source contract показатель остаётся техническим.

Редактор GPT-OSS использует универсальный системный промпт и программно подготовленные утверждения. Первая строка направления создаётся кодом. Schema/ref/numeric/time checks и semantic pass допускают текст либо заменяют его программным fallback. Semantic pass сам может ошибаться; отрицательные реальные примеры входят в регрессии. Без финального направления LLM не вызывается.

`generation.queue_admission_verified` должен оставаться false, пока оператор не подтвердил единый admission всех существующих LLM-исполнителей. Самостоятельный file lock не координирует удалённые/legacy curl-пути. Этот флаг не является независимым разрешением на deployment.


## Direct Brain LLM news (2026-12-06)

`[explanations.market_context] brain_llm_news = true` enables the optional,
default-off reader of `brain_llm` and original `brain_{press}_news`, with verified
UTC publication columns in `brain_news_publication_time`. No Model77/78 service,
dataset, materialized ensemble table or new classifier is required. Existing
source tables are prerequisites; an unavailable background leaves model evidence
and trading untouched (`news_error` is internal).

B1 reuses a compressed immutable artifact for 60 seconds; children only read it.
Only a snapshot already attached to the provider manifest is used, and only if
its post-read observed time precedes the decision/evidence cutoff. Opening an
old Details cannot fetch today's news into that historical explanation. The
bounded candidate pool is 128 newest source IDs per publisher, not a claim of
complete news coverage. At most three articles are selected by absolute median
base-minus-quote rating, committee agreement, coherence and publication time;
source diversity and conservative URL/headline/body dedupe follow. Selection
does not receive the trading direction. Legacy out-of-scale scores are rejected;
zero medians are omitted because old zero ratings can be error placeholders.
Scores and consensus are opinions, not returns or trading probabilities.

All 10 absolute + 5 additional aligned decision factors remain in stored evidence
and prompt subjects. Source prose can be shortened for the prompt budget; if it
still does not fit, generation falls back rather than deleting selected factors.

Predict uses the same typed queue with a nullable trade link, through the local
`POST /explanations/predict`. It requires an actual reconciled Core witness and
the current factor policy. The authenticated PHP page `explanation_predict`
uses CSRF-protected POST and never opens a trade. Existing installations must
apply the nullable-link migration explicitly; no startup DDL is performed.


## OpenRouter / аналитический черновик (локальное согласование)

Адаптер `openrouter_transport.OpenRouter` использует ту же фоновую задачу и
существующее хранилище receipts. Он не подключается к оценке новостей Brain LLM.
Секрет берётся только из переменной окружения; заголовки авторизации не входят в
receipts. Для локального Windows-теста ключ хранится отдельно через DPAPI.

Пример локального override (активация production требует отдельного согласования):

```toml
[explanations.generation]
provider = "openrouter" # "ollama" сохраняется как альтернатива
mode = "analyst"
model = "deepseek/deepseek-v4.1-flash-1017"
api_key_env = "OPENROUTER_API_KEY"
reasoning_effort = "high"
max_tokens = 8192 # общий выход, включая reasoning
timeout_seconds = 120
max_request_usd = 0.10
queue_admission_verified = false # существующий операторский gate не обходится
```

`data_collection=deny` и `zdr=true` обязательны внутри адаптера. Автоматического
ослабления, смены модели или HTTP-retry нет. Стоимость из `usage.cost`, usage,
провайдер и время сохраняются в штатном receipt. Ограничение стоимости запроса
рассчитывается консервативно по UTF-8-объёму текста и верхним тарифам маршрута.
Совокупный бюджет эксперимента $0.50 дополнительно резервирует локальный runner;
это не общий многопроцессный биллинг production.

`analyst.prepare` автоматически сохраняет 10+5, полный/отобранный баланс,
исходные строки, роли примеров, дедуплицированную статистику и дополнительный фон.
Семантические сведения и статистика используются, когда уже приложены к evidence;
отсутствие необязательных метрик не блокирует запрос. Ручные переводы и готовый
программный текст в запрос не входят. Содержательные провайдерские статистики
аналогов должны быть сохранены самим расчётом; адаптер их не восстанавливает и
не заменяет статистикой обучения Core.

Режим `llm_analyst_draft` имеет `publication_ready=false`: это черновик для
согласования, не доказанная семантическая проверка свободного анализа.
Существующий строгий редактор и программный fallback остаются прежними.
Для сравнения GPT-OSS допускает ограниченный per-request `num_ctx` до 32768 и
`max_request_bytes` до 262144; стандартные 8192/49152 не изменены.


## Экспериментальный rollout Signals (2026-12-06)

Платный worker остаётся только на cache_writer/B1. В generation задаются
`target_signal_ids=[38,198,439]`, `budget_id="details-20261206"`,
`budget_usd=0.50`, `prior_cost_usd=0.030972512`, `max_request_usd=0.10`.
Каждый новый сигнал атомарно резервирует $0.10 в существующем ArtifactStore под
штатным canonical MySQL pipeline lock. Это консервативный лимит: сейчас максимум
четыре новых запроса; неиспользованный резерв автоматически не освобождается.
Неизвестный результат HTTP сохраняет резерв и запрещает повторную оплату того же
сигнала после перезапуска. Фактические суммы, usage и ошибки остаются в receipts.
При отказе бюджета используется программный fallback, торговля продолжается.
Без корректной конфигурации бюджета cloud-вызов закрыт. Никаких новых таблиц.

Targets передаются в provider manifest и фильтруют Core capture до записи;
нецелевые Predict также отклоняются очередью. При узком rollout требуются
метаданные общего brain_neuronet80, history-таблиц и только выбранных
brain_signal80_38/198/439, а не миграция сотен конфигураций.

API-ключ — только B1, защищённый игнорируемый .env модели (штатный dotenv),
без ключа в Git/override JSON/receipts. Children не вызывают платный provider.
Отключение: explanations.enabled=false в config.local.json и штатный reload
только затронутого Model80 после завершения активной работы; либо отключить
generation.queue_admission_verified для сохранения программного варианта.
Signals читает только сохранённый результат, раскрываемый блок помечен
«Экспериментальный». publication_ready остаётся false.
