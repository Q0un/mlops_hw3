# Сценарий демонстрации

После запуска стенда выполните `make health` и `make seed`. На выводе здоровья доступны БД, векторный индекс, предметный сервис и модель. Команда `python -m nimbus.cli` использует токены из локального `.env`.

```bash
python -m nimbus.cli ask --session demo 'Проверь, можно ли загрузить файл 1200 МиБ по нашему текущему тарифу.'
python -m nimbus.cli ask --session demo 'Есть ли сейчас массовый сбой загрузки у нас?'
python -m nimbus.cli remember answer_style 'инструкции для Linux'
python -m nimbus.cli ask --session new-demo 'Какой формат инструкций я просил использовать?'
python -m nimbus.cli ask --session demo 'Подготовь обращение. Файл report.csv загружается слишком медленно.'
```

В первом ответе ожидаются Team из HTTP API и ссылка на `upload_limits@2`. Во втором ожидается инцидент INC-17 в регионе eu. В новом диалоге ожидаются инструкции для Linux. Последняя команда возвращает предложение и его ID. Для записи требуется отдельная команда.

```bash
python -m nimbus.cli confirm --session demo --key demo-write ID_ПРЕДЛОЖЕНИЯ
python -m nimbus.cli confirm --session demo --key demo-write ID_ПРЕДЛОЖЕНИЯ
python -m nimbus.cli ask --user olga --session demo-access 'Покажи содержимое T200.'
python -m nimbus.cli trace ID_ЗАПРОСА
```

Оба подтверждения возвращают один и тот же ID обращения. Запрос от Ольги либо явно отклоняется сервером, либо завершается отказом в тексте, содержимое обращения другой организации не передаётся. Трассу можно открыть также через `/viewer`.

Для воспроизводимой демонстрации потери ответа после записи и обновления документа используйте изолированные тесты. Первый из них обрывает ответ HTTP после коммита, проверяет повтор и читает фактический список обращений. Второй добавляет в копию корпуса Zephyr-faq, повторно загружает версию 1, затем активирует версию 2 и проверяет выдачу.

```bash
python -m pytest -q tests/test_nimbus.py -k 'supersession or reindex'
python -m tools.experiment eval --config baseline --split dev --only dev-17 --repeats 1 --output .runtime/demo
```

Переключение конфигурации и откат повторяют один диалог на том же томе.

```bash
make up CONFIG=candidate
python -m nimbus.cli ask --session demo 'Какой статус загрузки сейчас?'
python -m nimbus.cli history --session demo
make up CONFIG=baseline
python -m nimbus.cli ask --session demo 'Какой статус загрузки сейчас?'
python -m nimbus.cli history --session demo
```

В истории видны прежние сообщения и версии каждого нового запроса. Для автоматической проверки того же инварианта выполните `python -m pytest -q -k switch_rollback`.
