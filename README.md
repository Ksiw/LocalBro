<div align="center">

# LocalBro

**One of the fastest MQTT brokers written in Rust (MQTT 5.0 / 3.1.1)**

**[Download the latest release / Скачать последнюю версию](https://github.com/Ksiw/LocalBro/releases/latest)**

[![Protocol](https://img.shields.io/badge/MQTT-5.0%20%7C%203.1.1-blue?style=flat-square)](#features)
[![License](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-green?style=flat-square)](LICENSE-MIT)
[![Telegram](https://img.shields.io/badge/Telegram-MQTT%20Control%20RS-26A5E4?style=flat-square&logo=telegram)](https://t.me/mqtt_control_rs)

**[English](#english)** · **[Русский](#русский)**

Part of the **[MQTT Control RS](https://mqtt-control-rs.pages.dev/)** ecosystem · Open-source binary releases for **Linux** and **Windows**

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

**LocalBro** is a high-performance MQTT broker supporting MQTT 5.0 and 3.1.1. Optimized for single-board computers and embedded systems, it combines low resource usage with high throughput on platforms ranging from compact ARM devices to servers.

The built-in terminal user interface (TUI) lets you configure the broker, manage users and monitor activity in real time, locally or over SSH.

### Features

- **Protocols & Transports:** MQTT `5.0` and `3.1.1`, TCP (`1883`), WebSocket (`/mqtt`), TLS (`MQTTS`), WSS.
- **Terminal TUI:** system overview, live client & traffic telemetry, user and server settings management.
- **Built-in Console:** command history (`↑` / `↓`), `Tab` autocomplete, timestamps, `1000`-line scrollable output buffer.
- **Users & ACL:** **Argon2id** password hashing, `r` / `w` / `rw` / `deny` permissions, one-time device keys (`user genkey`).
- **Bridge:** topic forwarding to an upstream MQTT broker with TLS support.
- **Background Daemon & CLI:** Unix/Windows socket control (`localbro ctl ...`, `--json`, `ctl -` stdin pipe), persistent broker `auto_start` state across restarts.
- **6 UI Languages:** `en`, `ru`, `zh`, `es`, `de`, `fr` (switchable on the fly via `lang`).

On Windows, the control listener uses `127.0.0.1:19883`. The daemon and CLI must run under the same Windows account. The daemon stores a new DPAPI protected control token at `%LOCALAPPDATA%\LocalBro\localbro.ctl` on each start. If you override the token path with `--socket`, use the same path for the daemon and CLI.

### Slow subscribers and QoS 0

Each connected subscriber has a bounded output queue. When a subscriber falls behind, newer deliveries can evict its oldest queued QoS 0 messages. The broker keeps the remaining messages in arrival order and counts skipped messages in `output_drops`. Queue pressure at that subscriber alone does not pause the publisher for QoS 0. For cached, grouped QoS 0 fanout (at least nine recipients), the reactor briefly slows reads from an eligible publisher when more than half of the recipients have backed up. Each pause ends once at most a quarter remain slow or after 20 ms. Other topics on the same publisher connection share this delay. Worker queues also apply backpressure under load.

Eviction applies to complete messages waiting for encoding. Bytes already encoded or handed to TCP reach the reader first. QoS 1 and 2 messages are protected from eviction. If a new QoS 0 message cannot fit, the broker skips it. The queue spans all topics on the connection.

### Reconnecting with the same Client ID

When a device reconnects while its old connection is still open, LocalBro queues the old connection for closure separately from message delivery. In a test on an Orange Pi, all 60,000 replacement connections received messages across 50 waves of 500 devices, five waves of 2,000 and five waves of 5,000.

The [seven-broker comparison](https://dev.to/hiki_stewart_375ddb31dff8/introducing-localbro-a-rust-mqtt-broker-with-a-tui-cli-and-a-7-broker-performance-benchmark-47pb) covers an earlier build, LocalBro v0.7.18.

### Download & Install

Download the latest Linux packages and Windows installer from **[LocalBro Releases](https://github.com/Ksiw/LocalBro/releases/latest)** or **[mqtt-control-rs.pages.dev/en/localbro/](https://mqtt-control-rs.pages.dev/en/localbro/)**.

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

Run `localbro` to open the terminal interface. Installation and reinstallation enable and start the systemd service. Upgrades preserve a disabled service. To enable it manually, run `sudo systemctl enable --now localbro.service`. Linux package installation via `sudo` grants the installing account access to the service's control socket. That account can use `localbro` or `localbro ctl status` to control the service from the same terminal or an SSH session. Access to the system socket is limited to the installing account, the service account, and root.

The service runs as `localbro`, listens on `0.0.0.0:1883` without authentication by default, and stores its configuration and data in `/var/lib/localbro`. An upgrade copies an existing `/etc/localbro/broker.json` if the new configuration is missing. If the old version stored retained messages in its temporary directory, stop both versions and restore trusted retained data to `/var/lib/localbro/data/storage` as user `localbro`. An explicit `storage_dir` in the configuration still takes precedence.

On Debian, Ubuntu and Armbian, `sudo apt remove localbro` keeps the service data. Use `sudo apt purge localbro` to delete `/var/lib/localbro` and `/var/lib/localbro-access` with all their contents. This also deletes the legacy `/etc/localbro/broker.json` so the next installation cannot restore it. Other files in `/etc/localbro` are preserved.

Linux release packages are built on Ubuntu 24.04 and target glibc 2.39 or newer. On older systems, build from source.

#### Windows (`x86_64`)

- Installer: `localbro-*-x86_64-setup.exe` (available in **[Releases](../../releases/latest)**)
- Configuration and broker data are stored under `%LOCALAPPDATA%\LocalBro`. The uninstaller offers to delete this account's data. Silent uninstall (`/S`) deletes this directory and all its contents without prompting. For an upgrade from a version that used a config beside the installer binary, copy that config to `%LOCALAPPDATA%\LocalBro\broker.json` if you want to keep it. Close the TUI before uninstalling. The uninstaller requests a graceful daemon shutdown.

### Quick Start

#### First launch

1. After installation, run `localbro` in a terminal to open the control panel.
2. Press `F4` to open settings. Use the arrow keys to select a setting and `Enter` to change it. Choose your preferred language under **Interface Language**.
3. Under **Network: Bind Mode**, choose where clients can connect from.
   - **LocalOnly (127.0.0.1)** accepts connections from this computer only.
   - **LocalNetwork (0.0.0.0)** is the default and listens on all IPv4 interfaces. Choose this for devices on your network and restrict access to trusted networks with your firewall.
4. Under **Access: Require Auth**, enable authentication to require a username and password. Press `F3`, then `a` to add a user. For a local test without credentials, disable authentication.
5. Press `F4`, then `s` to save. Select **▶ Start** and press `Enter`. If the broker is already running, select **↻ Restart** to apply the changes.

If the port is already in use, open settings with `F4`, change the MQTT port, save with `s` and select **▶ Start**.

When the status shows **RUNNING**, connect your MQTT client to the broker’s IP address on port `1883` (default). On the same computer, use `127.0.0.1`.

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

### License & Contacts

- **License:** Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
- **Third-Party Notices:** [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt)
- **Contributing:** See [CONTRIBUTING.md](CONTRIBUTING.md)
- **Community & Support:** [Telegram @mqtt_control_rs](https://t.me/mqtt_control_rs) · `stewhiki@gmail.com`

---

## Русский

**LocalBro** — высокопроизводительный MQTT-брокер с поддержкой MQTT 5.0 и 3.1.1, оптимизированный для одноплатных компьютеров и встраиваемых систем. Низкие требования к ресурсам и высокая пропускная способность позволяют использовать его как на компактных ARM-устройствах, так и на полноценных серверах.

Встроенный текстовый интерфейс (TUI) позволяет настраивать брокер, управлять пользователями и наблюдать за его работой в реальном времени — локально или через SSH.

### Возможности

- **Протоколы и транспорт:** MQTT `5.0` и `3.1.1`, TCP (`1883`), WebSocket (`/mqtt`), TLS (`MQTTS`), WSS.
- **TUI-панель в терминале:** системная информация, живая телеметрия клиентов и трафика, управление пользователями и настройками.
- **Встроенная консоль:** история команд (`↑` / `↓`), автодополнение (`Tab`), метки времени, `1000` строк буфера с прокруткой.
- **Пользователи и ACL:** хэширование паролей **Argon2id**, права `r` / `w` / `rw` / `deny`, генерация одноразовых ключей устройств (`user genkey`).
- **Bridge (мост):** проброс топиков к внешнему MQTT-брокеру с поддержкой TLS.
- **Фоновый демон и CLI-автоматизация:** управление через сокет (`localbro ctl ...`, `--json`, pipe `ctl -`), сохранение состояния брокера (`auto_start`) между перезапусками.
- **6 языков интерфейса:** `ru`, `en`, `zh`, `es`, `de`, `fr` (переключение на лету командой `lang`).

### Медленные подписчики и QoS 0

У каждого подключённого подписчика своя ограниченная очередь. Когда подписчик отстаёт, новые доставки могут вытеснять его старейшие ожидающие сообщения QoS 0. Оставшиеся сообщения сохраняют порядок. Брокер учитывает пропуски в `output_drops`. Переполнение у одного подписчика само по себе не ставит издателя QoS 0 на паузу. При групповой доставке по кэшированному маршруту QoS 0 (от девяти получателей) реактор может замедлить чтение соединения издателя, если отстаёт больше половины получателей. Пауза заканчивается, когда отстаёт не более четверти, либо через 20 мс. Она затрагивает и другие топики того же соединения. При общей перегрузке действуют также ограничения очередей воркеров.

Вытесняются только целые сообщения, ожидающие кодирования. Уже закодированные или переданные TCP данные читатель получит раньше. QoS 1 и 2 защищены от вытеснения. Если новое сообщение QoS 0 не помещается, брокер пропускает его. Очередь общая для топиков одного соединения.

### Переподключение с прежним Client ID

Если устройство вернулось, пока старое соединение ещё открыто, LocalBro ставит команду закрытия в отдельную очередь. На стенде с Orange Pi доставка возобновилась во всех 60 000 случаях. Провели 50 волн по 500 устройств, пять по 2000 и пять по 5000.

В [сравнении семи брокеров](https://habr.com/ru/articles/1117110/) использовалась более ранняя версия LocalBro v0.7.18.

### Скачать и установить

Свежие пакеты для Linux и установщик для Windows доступны в разделе **[LocalBro Releases](https://github.com/Ksiw/LocalBro/releases/latest)** и на сайте **[mqtt-control-rs.pages.dev/ru/localbro/](https://mqtt-control-rs.pages.dev/ru/localbro/)**.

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

При установке и переустановке служба systemd включается и запускается автоматически. При обновлении отключённая служба остаётся отключённой. Для ручного запуска выполните `sudo systemctl enable --now localbro.service`. Служба работает от пользователя `localbro`, по умолчанию слушает `0.0.0.0:1883` без авторизации и хранит настройки и данные в `/var/lib/localbro`. При обновлении существующий `/etc/localbro/broker.json` копируется, если нового конфига ещё нет. Проверить системную службу можно командой `sudo localbro ctl status`. Если старая версия хранила retained-сообщения во временном каталоге, остановите оба экземпляра и восстановите проверенные данные в `/var/lib/localbro/data/storage` от имени пользователя `localbro`. Явный `storage_dir` в конфигурации имеет приоритет.

На Debian, Ubuntu и Armbian команда `sudo apt remove localbro` сохраняет данные. Команда `sudo apt purge localbro` удаляет каталоги `/var/lib/localbro` и `/var/lib/localbro-access` со всем содержимым. Также удаляется старый файл `/etc/localbro/broker.json`, чтобы его настройки не восстановились при следующей установке. Остальные файлы в `/etc/localbro` сохраняются.

Linux-пакеты собираются на Ubuntu 24.04 и рассчитаны на glibc 2.39 или новее. На более старых системах собирайте из исходников.

#### Windows (`x86_64`)

- Установщик: `localbro-*-x86_64-setup.exe` (в разделе **[Releases](../../releases/latest)**)
- Конфигурация и данные хранятся в `%LOCALAPPDATA%\LocalBro`. При удалении программа предложит удалить данные этой учётной записи. Тихое удаление (`/S`) удаляет этот каталог со всем содержимым без подтверждения. Если старая версия хранила конфиг рядом с исполняемым файлом, при обновлении его можно скопировать в `%LOCALAPPDATA%\LocalBro\broker.json`. Перед удалением закройте TUI. Деинсталлятор сам отправит демону команду завершения работы.

### Быстрый старт

#### Первый запуск

1. После установки выполните в терминале `localbro`. Откроется панель управления брокером.
2. Нажмите `F4`, чтобы открыть настройки. Выбирайте пункты стрелками ↑ и ↓, меняйте значения клавишей `Enter`. В пункте **Язык интерфейса (Language)** выберите удобный язык.
3. В разделе **Сеть: Режим доступа (Bind)** укажите, откуда будут подключаться клиенты.
   - **LocalOnly (127.0.0.1)** — только с этого компьютера.
   - **LocalNetwork (0.0.0.0)** — режим по умолчанию, доступный с других устройств в сети. Брокер будет слушать все IPv4-интерфейсы. Ограничьте доступ доверенными сетями в настройках файрвола.
4. Чтобы клиенты подключались по логину и паролю, включите **Доступ: Требовать авторизацию**. Нажмите `F3`, затем `a`, чтобы добавить пользователя. Для локального теста без пароля выберите **Анонимный доступ**.
5. Нажмите `F4`, затем `s`, чтобы сохранить настройки. Выберите **▶ Старт** и нажмите `Enter`. Если брокер уже работает, выберите **↻ Перезапуск**, чтобы применить изменения.

Если внизу окна появится сообщение **Порт занят**, нажмите `F4`, измените порт MQTT, сохраните настройки клавишей `s` и выберите **▶ Старт**.

Когда появится статус **RUNNING**, подключите MQTT-клиент к IP-адресу брокера. На том же компьютере используйте `127.0.0.1`, на другом устройстве — локальный IP-адрес компьютера с LocalBro. Порт MQTT по умолчанию — `1883`.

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

### Лицензия и контакты

- **Лицензия:** Двойная лицензия [MIT](LICENSE-MIT) или [Apache-2.0](LICENSE-APACHE).
- **Сторонние компоненты:** [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt)
- **Участие в разработке:** [CONTRIBUTING.md](CONTRIBUTING.md)
- **Сообщество и связь (в т.ч. по PR/Issues):** [Telegram @mqtt_control_rs](https://t.me/mqtt_control_rs) · `stewhiki@gmail.com`
