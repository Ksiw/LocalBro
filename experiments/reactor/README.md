# Экспериментальный реактор

Сборка и проверка:

```sh
cargo test --offline --manifest-path experiments/reactor/Cargo.toml
cargo build --offline --release --manifest-path experiments/reactor/Cargo.toml
```

Запуск без дискового хранения:

```sh
experiments/reactor/target/release/localbro-reactor-experiment 127.0.0.1:22883 4
```

Для сохранения retained-сообщений укажите каталог:

```sh
experiments/reactor/target/release/localbro-reactor-experiment 127.0.0.1:22883 4 /путь/к/каталогу
```

Необязательный четвёртый аргумент задаёт интервал снимков в секундах; по
умолчанию — 600. Изменения retained сначала обрабатываются в памяти, а снимок
пишется в фоне, при изменениях и при штатном завершении по SIGINT или SIGTERM.
После аварии изменения со времени последнего снимка могут потеряться. Файл
снимка имеет собственный формат экспериментального реактора и не совместим со
снимками основного LocalBro. Один каталог может использовать только один процесс.

Постоянные MQTT 3.1.1 сессии и их очереди хранятся в памяти и теряются при
перезапуске. Для разработки доступен незавершённый прототип QoS 2 через
`LOCALBRO_EXPERIMENTAL_QOS2_INBOUND=1`; по умолчанию он отключён. Требуются
аудит, дополнительные проверки отказов, совместимости и нагрузки. MQTT 5 включается через
`LOCALBRO_EXPERIMENTAL_MQTT5=1`. TLS и авторизация доступны в экспериментальной
сборке ниже. См. [ограничения относительно 0.7.18](MIO_PARITY.md). Эксперимент не предназначен для промышленного
применения.

Внешние проверки прототипа QoS 2 с `mosquitto_pub` и `mosquitto_sub`:

```sh
cargo build --offline --release --manifest-path experiments/reactor/Cargo.toml
python3 experiments/reactor/scripts/mosquitto_qos2.py
python3 experiments/reactor/scripts/mosquitto_qos2_concurrent.py
```

Сценарии запускают отдельный брокер на случайном локальном порту с включённым
экспериментальным QoS 2, проверяют порядок и повторы сообщений и завершают его.

Экспериментальная сборка с TLS и авторизацией (внешний auth smoke требует
`mosquitto_pub`, `mosquitto_sub`, `openssl` и `libargon2`):

```sh
cargo build --offline --features security-preparation --manifest-path experiments/reactor/Cargo.toml
cargo test --offline --features security-preparation --manifest-path experiments/reactor/Cargo.toml
python3 experiments/reactor/scripts/tls_smoke.py
python3 experiments/reactor/scripts/auth_smoke.py
```

TLS и авторизация отключены по умолчанию. Для авторизации требуются одновременно
`LOCALBRO_EXPERIMENTAL_AUTH=1`, `LOCALBRO_AUTH_PASSWORDS` и `LOCALBRO_AUTH_ACL`.
Используются Argon2id-пароли и формат ACL основного брокера. Анонимные подключения
по умолчанию запрещены; `LOCALBRO_AUTH_ALLOW_ANONYMOUS=1` разрешает их, но ACL
продолжает применяться. В этом прототипе анонимный CONNECT не должен содержать
ни имени, ни пароля: имя без пароля отклоняется, что строже основного брокера. Файлы загружаются при запуске: после изменения правил
требуется перезапуск. Пароли в MQTT без TLS передаются по сети открытым текстом.

Для отдельного экспериментального TLS listener задаются `LOCALBRO_TLS_CERT`,
`LOCALBRO_TLS_KEY`, необязательный `LOCALBRO_TLS_BIND` (по умолчанию
`127.0.0.1:28883`) и один из двух взаимоисключающих флагов:
`LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED=1` при включённой авторизации или
`LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS=1` для явно анонимного режима без ACL.
Опциональные `LOCALBRO_TLS_CLIENT_CA` и `LOCALBRO_TLS_REQUIRE_CLIENT_CERT=1`
включают проверку клиентского сертификата. mTLS не заменяет MQTT-авторизацию:
при включённом auth клиенту всё равно нужны учётные данные. Обычный listener
остаётся отдельным и не шифруется. Неполная или неверная конфигурация завершает
запуск с ошибкой.

Это экспериментальные возможности, не промышленная конфигурация безопасности.
