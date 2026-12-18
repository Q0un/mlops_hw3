# ML Ops · ДЗ 3 · NimbusDesk

Потоковый агент поддержки с RAG, памятью, проверкой текущего состояния и созданием обращений по отдельному подтверждению. Условие, отчёт и демонстрация доступны в репозитории. [Условие](ASSIGNMENT.md) · [Отчёт](reports/REPORT.md) · [Демонстрация](reports/DEMO.md)

## Запуск

Нужны Docker с Compose v2, Python 3.13 и доступ к модели с потоковым API Chat Completions. Агент использует потоковую генерацию для справочных ответов и JSON-план для неоднозначных запросов и черновиков. Однозначные операции с состоянием проходят через проверяемые инструменты. Нужен контекст от 8192 токенов. Штатный вызов инструментов на стороне модели не требуется.

```bash
python3.13 -m venv .venv
.venv/bin/pip install -r requirements-test.txt
make env
make up PYTHON=.venv/bin/python
make health PYTHON=.venv/bin/python
make seed PYTHON=.venv/bin/python
```

`make env` один раз создаёт локальный `.env` с индивидуальными непрозрачными токенами и секретом для сервисных запросов. Для внешнего поставщика добавьте туда `LLM_URL` с префиксом API, `LLM_MODEL` и `LLM_API_KEY`. Для расчёта стоимости задайте `LLM_INPUT_USD_PER_MILLION` и `LLM_OUTPUT_USD_PER_MILLION`. Ключи и пароли не попадают в экспорт. Для работы модели нужны поддержка `stream`, `max_tokens` и JSON в тексте. `stream_options.include_usage` нужен для учёта токенов. Сервис здоровья показывает доступность обязательных зависимостей и модели отдельными полями.

### Модель локально

Можно запустить llama.cpp b8648 на хосте. На Apple Silicon это позволяет использовать Metal вне Docker. Для Qwen2.5 3B Q4_K_M с несколькими слотами выделите не менее 8 ГБ свободной памяти. Для подбора числа слотов сравните нагрузку с `-np 1` и `-np 4`. В llama.cpp `-c` задаёт общий контекст между слотами. [Релиз llama.cpp](https://github.com/ggml-org/llama.cpp/releases/tag/b8648) · [Квантованные веса Qwen](https://huggingface.co/bartowski/Qwen2.5-3B-Instruct-GGUF/tree/f302c64a2269a69fb27b2f9473b362f5bb8e78d8)

```bash
mkdir -p weights
curl -fL 'https://huggingface.co/bartowski/Qwen2.5-3B-Instruct-GGUF/resolve/f302c64a2269a69fb27b2f9473b362f5bb8e78d8/Qwen2.5-3B-Instruct-Q4_K_M.gguf' \
  -o weights/qwen2.5-3b-instruct-q4_k_m.gguf
shasum -a 256 weights/qwen2.5-3b-instruct-q4_k_m.gguf
llama-server -m weights/qwen2.5-3b-instruct-q4_k_m.gguf --alias qwen2.5-3b-instruct \
  --host 0.0.0.0 --port 8081 -c 32768 -np 4 -ngl 99
```

SHA-256 весов `9c9f56a391a3abbd5b89d0245bf6106081bcc3173119d4229235dd9d23253f94`. Агент в Compose по умолчанию обращается к `http://host.docker.internal:8081/v1`. Для контейнерного CPU-профиля добавьте `LLM_URL=http://llm:8081/v1` в `.env`, затем выполните `make local-model` и `make up`.

### Команды

| Команда | Результат |
|---|---|
| `make up` | Собирает и запускает стенд, ждёт готовности |
| `make health` | Показывает состояние агента, БД, индекса, HTTP-сервиса и LLM |
| `make seed` | Переиндексирует выданный корпус и повторяет загрузку начальных обращений |
| `make test` | Валидирует входные данные и проверяет контракты с управляемыми сбоями |
| `make dev CONFIG=baseline` | Прогоняет сценарии разработки с моделью |
| `make eval CONFIG=baseline` | Прогоняет eval и дополнительные сценарии по два раза |
| `make load CONFIG=baseline CONCURRENCY=4` | После 6 запросов прогрева измеряет 30 запросов |
| `make rebuild-memory` | Пересоздаёт векторы из актуальных записей PostgreSQL |
| `make release CONFIG=baseline` | Запускает тесты и проверяет артефакты оценки и нагрузки выбранной версии |
| `make down` | Останавливает сервисы, тома сохраняются |
| `make clean` | Удаляет тома этого Compose-проекта, включая диалоги, память, трассы, индекс и созданные обращения |

Передайте `PYTHON=.venv/bin/python`, если окружение не активировано. `make eval` перезапускает учебный агент в сценарии на долговечность данных. Для eval используйте локальный стенд без постороннего трафика. Пространства сценариев изолированы и удаляются после выгрузки состояний. Исходные данные и артефакты остаются на диске после `make clean`.

Для проверки PostgreSQL через ASGI без открытых портов существует режим `--offline-real --pglite-package ./node_modules/@electric-sql/pglite`. Он использует настоящие GGUF-веса через процесс `llama-completion`, PostgreSQL в WASM с pgvector и внутренние вызовы HTTP через ASGI. Нужны Node.js 24 и `@electric-sql/pglite@0.3.15`. Переменные `LLAMA_COMPLETION` и `LLAMA_WEIGHTS` задают пути к бинарнику и весам. `LLAMA_GPU_LAYERS=0` запускает CPU-режим. `LLAMA_SLOTS` и `LLAMA_THREADS` задают параллелизм и потоки этого транспорта. Без `--pglite-package` режим ASGI использует SQLite. Производственное окружение Compose всегда использует PostgreSQL с pgvector.

Команды для воспроизведения экспортированных измерений после установки зависимостей и скачивания весов:

```bash
npm install --prefix .runtime --no-save @electric-sql/pglite@0.3.15
export LLAMA_COMPLETION=/путь/к/llama-completion
export LLAMA_WEIGHTS="$PWD/weights/qwen2.5-3b-instruct-q4_k_m.gguf"
export LLAMA_GPU_LAYERS=0 LLAMA_SLOTS=1 LLAMA_THREADS=6
for variant in baseline candidate; do
  python -m tools.experiment eval --offline-real --pglite-package .runtime/node_modules/@electric-sql/pglite \
    --config "$variant" --jobs 1 --repeats 2 --output .runtime/results
done
for level in 1 4 8; do
  python -m tools.experiment load --offline-real --pglite-package .runtime/node_modules/@electric-sql/pglite \
    --config baseline --concurrency "$level" --output .runtime/results
done
```

Команда eval выгружает карточки для ручной проверки. Сохраните выставленные оценки в файле с суффиксом `-manual.jsonl`, затем запустите `python -m tools.experiment summarize --output .runtime/results`.

## Клиент и API

```bash
python -m nimbus.cli ask --session upload 'У нас не загружается файл размером 1200 МиБ. Проверь наш тариф.'
python -m nimbus.cli remember answer_style 'инструкции для Linux'
python -m nimbus.cli ask --session new 'Какой формат инструкций я просил использовать?'
python -m nimbus.cli ask --session upload 'Подготовь обращение. Загрузка очень медленная.'
python -m nimbus.cli confirm --session upload --key create-1 <ID_ПРЕДЛОЖЕНИЯ>
python -m nimbus.cli trace <ID_ЗАПРОСА>
```

`POST /messages` принимает `session`, `text`, `idempotency_key`. `POST /confirm` принимает `session`, `proposal_id`, `idempotency_key`. Оба возвращают SSE с событиями `request`, `text`, `done` и `error`. В `done` доступны собранный текст, источники, черновик или подтверждённое обращение. `GET /requests/{id}` показывает состояние и фактическую версию, `GET /sessions/{session}` выдаёт историю владельца, `GET /traces/{id}` выгружает трассу. Встроенный просмотрщик доступен по `http://127.0.0.1:8080/viewer`. Введите токен того же пользователя и ID запроса.

`PUT /memory/{key}` сохраняет значение, `PATCH` меняет существующее, `DELETE` удаляет. Для документации доступных полей смотрите `/docs`, для схем инструментов `/tool-schemas`. У одного диалога может быть один выполняющийся запрос. Второй получает HTTP 409. Идемпотентность действует в пределах пространства запуска, владельца и диалога. Повтор с совпадающим телом возвращает сохранённый результат. Для начала новой попытки после частичного ответа используйте новый ключ. Для технического подтверждения повтор с новым ключом остаётся безопасным, запись привязана к идентификатору предложения.

Для компактной автоматической проверки SQL и API подходит `make test`. Полная защищённая проверка с настоящей моделью запускается командами eval и load. Для функциональных тестов ключи модели не нужны.
