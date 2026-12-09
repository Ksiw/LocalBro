<div align="center">

# LocalBro

**Fast standalone MQTT 5.0 / 3.1.1 broker with interactive TUI, built-in console, and background daemon**

[![Protocol](https://img.shields.io/badge/MQTT-5.0%20%7C%203.1.1-blue?style=flat-square)](#features)
[![License](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-green?style=flat-square)](LICENSE-MIT)
[![Telegram](https://img.shields.io/badge/Telegram-MQTT%20Control%20RS-26A5E4?style=flat-square&logo=telegram)](https://t.me/mqtt_control_rs)

**[English](#english)** · **[Русский](#русский)**

Part of the **[MQTT Control RS](https://mqtt-control-rs.ru)** ecosystem · Open-source binary releases for **Linux** and **Windows**

</div>

---

## Screenshots / Интерфейс

<table>
  <tr>
    <td align="center" width="50%">
      <img src="assets/localbro-console.png" alt="LocalBro TUI Console" />
      <br />
      <sub><b>Console</b> — commands, Tab autocomplete, timestamps, live telemetry</sub>
    </td>
    <td align="center" width="50%">
      <img src="assets/localbro-help.png" alt="LocalBro TUI Help" />
      <br />
      <sub><b>Help & Daemon</b> — daemon controls and keyboard shortcuts</sub>
    </td>
  </tr>
</table>

---

## English

### Features

- **Protocols & Transports:** MQTT `5.0` and `3.1.1`, TCP (`1883`), WebSocket (`/mqtt`), TLS (`MQTTS`), WSS.
- **Terminal TUI:** system overview, live client & traffic telemetry, user and server settings management.
- **Built-in Console:** command history (`↑` / `↓`), `Tab` autocomplete, timestamps, `1000`-line scrollable output buffer.
- **Users & ACL:** **Argon2id** password hashing, `r` / `w` / `rw` / `deny` permissions, one-time device keys (`user genkey`).
- **Bridge:** topic forwarding to an upstream MQTT broker with TLS support.
- **Background Daemon & CLI:** Unix/Windows socket control (`localbro ctl ...`, `--json`, `ctl -` stdin pipe), persistent broker `auto_start` state across restarts.
- **6 UI Languages:** `en`, `ru`, `zh`, `es`, `de`, `fr` (switchable on the fly via `lang`).

On Windows, the control listener uses `127.0.0.1:19883`. The daemon and CLI must run under the same Windows account. The daemon stores a new DPAPI protected control token at `%LOCALAPPDATA%\LocalBro\localbro.ctl` on each start. If you override the token path with `--socket`, use the same path for the daemon and CLI.

### Download & Install

Download the latest Linux packages and Windows installer from **[LocalBro Releases](https://github.com/Ksiw/LocalBro/releases/latest)** or **[mqtt-control-rs.ru/en/localbro](https://mqtt-control-rs.ru/en/localbro)**.

#### Linux

**One-line install (Debian, Ubuntu, Armbian, Fedora, Arch):**

```bash
curl -fsSL https://raw.githubusercontent.com/Ksiw/LocalBro/main/scripts/install.sh | sh
```

The script detects your architecture and package manager (`apt`, `dnf`/`yum`, or `pacman`), verifies the package SHA-256 checksum against `release.json`, and installs the latest release.

**Manual package install:**

| Platform | Package | Install |
|---|---|---|
| **Debian / Ubuntu (`x86_64`)** | `localbro_*_amd64.deb` | `sudo apt install ./localbro_*_amd64.deb` |
| **Debian / Ubuntu / Armbian SBC (`arm64`)** | `localbro_*_arm64.deb` | `sudo apt install ./localbro_*_arm64.deb` |
| **Linux RPM (`x86_64`)** | `localbro-*.x86_64.rpm` | `sudo dnf install ./localbro-*.x86_64.rpm` |
| **Arch Linux (`x86_64`)** | `localbro-*.pkg.tar.zst` | `sudo pacman -U localbro-*.pkg.tar.zst` |

Run `localbro` to open the terminal interface. For a broker that runs in the background as a system service, enable it with `sudo systemctl enable --now localbro.service`. Linux package installation via `sudo` grants the installing account access to the service's control socket. That account can use `localbro` or `localbro ctl status` to control the service from the same terminal or an SSH session. Access to the system socket is limited to the installing account, the service account, and root.

The service runs as `localbro`, listens on loopback with a fresh configuration, and stores its configuration and data in `/var/lib/localbro`. An upgrade copies an existing `/etc/localbro/broker.json` if the new configuration is missing. If the old version stored retained messages in its temporary directory, stop both versions and restore trusted retained data to `/var/lib/localbro/data/storage` as user `localbro`. An explicit `storage_dir` in the configuration still takes precedence.

Linux release packages are built on Ubuntu 24.04 and target glibc 2.39 or newer. On older systems, build from source.

#### Windows (`x86_64`)

- Installer: `localbro-*-x86_64-setup.exe` (available in **[Releases](../../releases/latest)**)
- Configuration and broker data are stored under `%LOCALAPPDATA%\LocalBro`. For an upgrade from a version that used a config beside the installer binary, copy that config to `%LOCALAPPDATA%\LocalBro\broker.json` if you want to keep it. Stop the daemon before running the uninstaller.

### Quick Start

```bash
# Open TUI (attaches to running daemon, or manages/starts it)
localbro

# Attach TUI strictly to an already running daemon
localbro --attach

# Run background daemon only
localbro --headless

# Control running daemon via CLI
localbro ctl status
localbro ctl stats --json
localbro ctl shutdown
```

| Shortcut / Button | Action |
|---|---|
| `F1` .. `F6` | Switch tabs (mouse clicks supported) |
| `s` | Save settings to config |
| `Shift+K` / `[ Start daemon ]` / `[ Kill daemon ]` | Start or stop background daemon (kill asks confirmation) |
| `q` / `Esc` / `[ Exit ]` | Close TUI (daemon keeps running in background) |

### Building from Source & Tests

```bash
cargo build --release --locked
cargo test --locked
```

### Performance comparison

Delivered messages per second in a 180-second TCP test per QoS mode:

| Broker | QoS 0 | QoS 1 | QoS 2 |
|---|---:|---:|---:|
| **LocalBro 0.7.18** | **4,121,614** | **1,024,306** | **585,300** |
| FlashMQ | 4,519,222 | 855,816 | 508,306 |
| Mochi MQTT 2.7.9 | 1,035,760 | 525,736 | 317,140 |
| Rumqttd 0.20.0 | 71,631 | 533,776 | 461,988 |
| NanoMQ 0.25.7 | 114,341 | 145,186 | 85,660 |
| EMQX 5.8.6 | 329,637 | 105,232 | 69,126 |
| Mosquitto 2.0.18 | 141,508 | 37,452 | 17,612 |

The broker ran on an AMD Ryzen 7 7730U; the load generator ran on an Orange Pi 5 Max over 1 Gbps Ethernet. The workload used MQTT 3.1.1, 64 publisher/subscriber pairs, 16-byte payloads, and no authentication or disk persistence. FlashMQ QoS 0 reached the receiver/network limit and delivered fewer messages than published; configurations and delivery rates differ between brokers. Latency, CPU, memory, configuration details and limitations are documented in the [full Habr article](https://habr.com/ru/articles/1117110/). The load generator and reproduction script are available in [mqtt_bench_rs](https://github.com/Ksiw/mqtt-bench-rs).

### Reproducing the MQTT throughput test

On Linux, install Python 3.8+ and the Rust/Cargo toolchain required by this repository. From the root of the LocalBro checkout, run:

```bash
python3 scripts/benchmark_mqtt.py
```

The script builds LocalBro and the load generator in release mode, then starts a temporary broker on `127.0.0.1`. Each rate is measured for 180 seconds after warm-up, with 64 publisher/subscriber pairs, MQTT 5, QoS 0, and 16 Tokio workers in the MQTT runtime and in the generator. To run a single rate, add `--rates 900000`.

`RESULT` reports send and delivery rates during the measurement, followed by totals after the queues settle. In `RESOURCES`, the CPU percentages refer to the whole machine. The broker and load generator share its CPU, so the result characterizes the machine and this workload together.

### License & Contacts

- **License:** Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
- **Third-Party Notices:** [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt)
- **Contributing:** See [CONTRIBUTING.md](CONTRIBUTING.md)
- **Community & Support:** [Telegram @mqtt_control_rs](https://t.me/mqtt_control_rs) · `stewhiki@gmail.com`

---

## Русский

### Возможности

- **Протоколы и транспорт:** MQTT `5.0` и `3.1.1`, TCP (`1883`), WebSocket (`/mqtt`), TLS (`MQTTS`), WSS.
- **TUI-панель в терминале:** системная информация, живая телеметрия клиентов и трафика, управление пользователями и настройками.
- **Встроенная консоль:** история команд (`↑` / `↓`), автодополнение (`Tab`), метки времени, `1000` строк буфера с прокруткой.
- **Пользователи и ACL:** хэширование паролей **Argon2id**, права `r` / `w` / `rw` / `deny`, генерация одноразовых ключей устройств (`user genkey`).
- **Bridge (мост):** проброс топиков к внешнему MQTT-брокеру с поддержкой TLS.
- **Фоновый демон и CLI-автоматизация:** управление через сокет (`localbro ctl ...`, `--json`, pipe `ctl -`), сохранение состояния брокера (`auto_start`) между перезапусками.
- **6 языков интерфейса:** `ru`, `en`, `zh`, `es`, `de`, `fr` (переключение на лету командой `lang`).

### Скачать и установить

Свежие пакеты для Linux и установщик для Windows доступны в разделе **[LocalBro Releases](https://github.com/Ksiw/LocalBro/releases/latest)** и на сайте **[mqtt-control-rs.ru/ru/localbro](https://mqtt-control-rs.ru/ru/localbro)**.

#### Linux

**Установка одной командой (Debian, Ubuntu, Armbian, Fedora, Arch):**

```bash
curl -fsSL https://raw.githubusercontent.com/Ksiw/LocalBro/main/scripts/install.sh | sh
```

Скрипт сам определяет архитектуру и пакетный менеджер (`apt`, `dnf`/`yum` или `pacman`), проверяет контрольную сумму SHA-256 по `release.json` и устанавливает свежий релиз.

**Ручная установка пакета:**

| Платформа | Пакет | Установка |
|---|---|---|
| **Debian / Ubuntu (`x86_64`)** | `localbro_*_amd64.deb` | `sudo apt install ./localbro_*_amd64.deb` |
| **Debian / Ubuntu / Armbian SBC (`arm64`)** | `localbro_*_arm64.deb` | `sudo apt install ./localbro_*_arm64.deb` |
| **Linux RPM (`x86_64`)** | `localbro-*.x86_64.rpm` | `sudo dnf install ./localbro-*.x86_64.rpm` |
| **Arch Linux (`x86_64`)** | `localbro-*.pkg.tar.zst` | `sudo pacman -U localbro-*.pkg.tar.zst` |

После первой установки системная служба остаётся выключенной. Для запуска выполните `sudo systemctl enable --now localbro.service`. Служба работает от пользователя `localbro`, с новым конфигом слушает только loopback и хранит настройки и данные в `/var/lib/localbro`. При обновлении существующий `/etc/localbro/broker.json` копируется, если нового конфига ещё нет. Проверить системную службу можно командой `sudo localbro ctl status`. Если старая версия хранила retained-сообщения во временном каталоге, остановите оба экземпляра и восстановите проверенные данные в `/var/lib/localbro/data/storage` от имени пользователя `localbro`. Явный `storage_dir` в конфигурации имеет приоритет.

Linux-пакеты собираются на Ubuntu 24.04 и рассчитаны на glibc 2.39 или новее. На более старых системах собирайте из исходников.

#### Windows (`x86_64`)

- Установщик: `localbro-*-x86_64-setup.exe` (в разделе **[Releases](../../releases/latest)**)
- Конфигурация и данные хранятся в `%LOCALAPPDATA%\LocalBro`. Если старая версия хранила конфиг рядом с исполняемым файлом, при обновлении его можно скопировать в `%LOCALAPPDATA%\LocalBro\broker.json`. Перед удалением остановите демон.

### Быстрый старт

```bash
# Открыть TUI (подключается к демону или запускает/управляет им)
localbro

# Подключиться строго к уже запущенному демону
localbro --attach

# Запустить только фонового демона
localbro --headless

# Управление работающим демоном из CLI
localbro ctl status
localbro ctl stats --json
localbro ctl shutdown
```

| Клавиша / кнопка | Действие |
|---|---|
| `F1` .. `F6` | Переключение вкладок (работает и клик мышью) |
| `s` | Сохранить настройки в конфиг |
| `Shift+K` / `[ Запустить демон ]` / `[ Убить демон ]` | Запустить или остановить фонового демона (остановка с подтверждением) |
| `q` / `Esc` / `[ Выход ]` | Закрыть TUI (демон продолжит работу в фоне) |

### Сборка из исходников и тесты

```bash
cargo build --release --locked
cargo test --locked
```

### Сравнение производительности

Доставлено сообщений в секунду при тестировании по TCP в течение 180 секунд на каждый режим QoS:

| Broker | QoS 0 | QoS 1 | QoS 2 |
|---|---:|---:|---:|
| **LocalBro 0.7.18** | **4,121,614** | **1,024,306** | **585,300** |
| FlashMQ | 4,519,222 | 855,816 | 508,306 |
| Mochi MQTT 2.7.9 | 1,035,760 | 525,736 | 317,140 |
| Rumqttd 0.20.0 | 71,631 | 533,776 | 461,988 |
| NanoMQ 0.25.7 | 114,341 | 145,186 | 85,660 |
| EMQX 5.8.6 | 329,637 | 105,232 | 69,126 |
| Mosquitto 2.0.18 | 141,508 | 37,452 | 17,612 |

Брокер работал на AMD Ryzen 7 7730U, генератор нагрузки — на Orange Pi 5 Max; сеть — Ethernet 1 Гбит/с. Нагрузка: MQTT 3.1.1, 64 пары издатель–подписчик, сообщения по 16 байт, без авторизации и дисковой персистентности. В тесте FlashMQ QoS 0 достигнут предел приёмника/сети, доставлено меньше сообщений, чем отправлено; конфигурации и доля доставки у брокеров различаются. Задержки, CPU, память, настройки и ограничения описаны в [статье на Хабре](https://habr.com/ru/articles/1117110/). Генератор нагрузки и скрипт воспроизведения доступны в [mqtt_bench_rs](https://github.com/Ksiw/mqtt-bench-rs).

### Как повторить замер производительности MQTT

На Linux понадобятся Python 3.8+ и Rust с Cargo. Из корня репозитория LocalBro запустите:

```bash
python3 scripts/benchmark_mqtt.py
```

Скрипт соберёт LocalBro и генератор в режиме release и запустит временный экземпляр брокера на `127.0.0.1`. Каждая ступень длится 180 секунд после прогрева. В тесте работают 64 пары издатель–подписчик, MQTT 5 и QoS 0. У MQTT-цикла и генератора по 16 рабочих потоков Tokio. Для одной ступени добавьте `--rates 900000`.

В строке `RESULT` указаны скорость отправки и доставки во время замера и итоговые счётчики после ожидания остатка. В `RESOURCES` загрузка каждого процесса указана в процентах от всей машины. Генератор и брокер работают на одном компьютере, поэтому результат относится к этому стенду и этой нагрузке.

### Лицензия и контакты

- **Лицензия:** Двойная лицензия [MIT](LICENSE-MIT) или [Apache-2.0](LICENSE-APACHE).
- **Сторонние компоненты:** [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt)
- **Участие в разработке:** [CONTRIBUTING.md](CONTRIBUTING.md)
- **Сообщество и связь (в т.ч. по PR/Issues):** [Telegram @mqtt_control_rs](https://t.me/mqtt_control_rs) · `stewhiki@gmail.com`
