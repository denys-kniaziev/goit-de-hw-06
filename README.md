# Homework 06 — Spark Streaming

Потокова обробка показників IoT: Kafka → ковзні вікна Spark → CSV-правила → Kafka-алерти.

## Середовище

- Kafka 4.0.2 у Docker (KRaft).
- Spark 3.5.10, Scala 2.12, Python 3.11 та Java 11 у WSL Ubuntu.
- Python 3.14 і kafka-python 3.0.13 для датчиків та читача у Windows.

## Запуск

Якщо Kafka вже працює на `127.0.0.1:9092`, використовується наявний брокер.
Для окремого середовища без запущеної Kafka:

```powershell
docker compose up -d --wait
```

Підготувати Python-клієнти та створити топіки:

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\python.exe create_topics.py
```

Топіки ДЗ6 відокремлені від попереднього завдання:

- `building_sensors_denys_kniaziev_hw06` — вхідні показники;
- `alerts_denys_kniaziev_hw06` — алерти.

В окремих терміналах запустити Spark, читач і два датчики:

```powershell
# Термінал 1: Spark
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\run_wsl.ps1

# Термінал 2: читання алертів
.venv\Scripts\python.exe consume_alerts.py --group-id hw06-view

# Термінал 3: датчик 101
.venv\Scripts\python.exe sensor_producer.py --id 101 --profile hot-dry

# Термінал 4: датчик 202
.venv\Scripts\python.exe sensor_producer.py --id 202 --profile hot-dry
```

Шляхи до наявних Spark і Python у WSL задані в `run_wsl.ps1`.
Конектор `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10` та залежності
завантажуються з Maven при першому запуску.

В іншому Linux-середовищі зі Spark 3.5.10:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 streaming.py
```

Один запуск генератора відповідає одному датчику з незмінним `id`.
Повідомлення містить `id`, `temperature`, `humidity` та `timestamp` у UTC.
Без профілю генеруються температура 25–45 °C та вологість 15–85%.
Профіль `hot-dry` звужує діапазони до 41–45 °C та 15–19%, `cold-wet` —
до 25–29 °C та 81–85%. Обидва профілі залишають дані в початкових межах.
Доступні параметри `--count`, `--interval`, `--seed`; без обмеження кількості
генератор працює до Ctrl+C.

## Агрегація та правила

`streaming.py` читає JSON із Kafka, перетворює час на Timestamp і видаляє
записи з відсутніми обов’язковими полями. Далі:

1. `withWatermark("timestamp", "10 seconds")`;
2. `window("timestamp", "1 minute", "30 seconds")`;
3. середні `t_avg` та `h_avg` за всіма датчиками в кожному вікні;
4. `crossJoin` із правилами та фільтрація;
5. запис JSON-алертів у Kafka.

Вікно має межі `[start, end)`. Один показник належить двом перекривним вікнам.
Використовується `append`: результати надходять після завершення вікна за watermark.
Watermark просувається разом із часом нових показників. Якщо датчики зупинити,
останні відкриті вікна можуть залишитися незавершеними.

[alerts_conditions.csv](alerts_conditions.csv) читається заново для кожного
мікробатчу із завершеними вікнами. Зміни правил застосовуються до наступних
результатів без зміни коду; вже опубліковані алерти не перераховуються.

| Код | Умова | Повідомлення |
| --- | --- | --- |
| 101 | 0 < h_avg < 40 | It's too dry |
| 102 | 60 < h_avg < 100 | It's too wet |
| 103 | -300 < t_avg < 30 | It's too cold |
| 104 | 40 < t_avg < 300 | It's too hot |

Межі порівнюються строго. Пара `-999,-999` вимикає відповідний показник.
Якщо в правилі активні обидва показники, повинні виконуватися обидві умови.
Один результат вікна може створити кілька алертів.

Вихідний JSON містить `window.start`, `window.end`, `t_avg`, `h_avg`,
`code`, `message` та час створення алерту `timestamp`.
Ключ Kafka складається з меж вікна та коду.

Checkpoint зберігає стан вікон і позиції джерела в `.checkpoints/alerts`.
Параметри потоку: `--bootstrap`, `--input-topic`, `--output-topic`,
`--conditions`, `--checkpoint`, `--run-seconds`.
Запис через `foreachBatch` має семантику at-least-once: повтор батчу після збою
може створити дублікати у Kafka. Однаковий ключ сам по собі їх не видаляє.

## Перевірки та результат

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\run_tests.ps1
```

Пройшли п’ять тестів: генерація показників, CSV-правила та строгі межі,
поєднання активних умов, перезавантаження CSV, справжня потокова агрегація
з watermark і відкиданням запізнілого запису.

У демонстрації два датчики з профілем `hot-dry` надіслали по 46 показників.
Для **92 показників** завершилися **3 вікна**; отримано **6 алертів**:
три з кодом 101 і три з кодом 104.
Межі вікон, середні та всі вихідні повідомлення звірені з незалежним
перерахунком вхідних даних.

[Документ із описом і скриншотами](ДЗ6_Denys_Kniaziev.docx)

- [Два одночасні датчики](screenshots/p1_sensors.png).
- [Середні, правила та підтвердження запису](screenshots/p2_window_alerts.png).
- [Алерти у Kafka](screenshots/p3_kafka_alerts.png).

Довідка: [Structured Streaming](https://spark.apache.org/docs/3.5.10/structured-streaming-programming-guide.html),
[інтеграція з Kafka](https://spark.apache.org/docs/3.5.10/structured-streaming-kafka-integration.html).
