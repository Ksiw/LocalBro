use serde::{Deserialize, Serialize};

// Built-in console strings in order: en, ru, zh, es, de, fr.
macro_rules! console_text {
    ($($field:ident: [$($message:literal),+ $(,)?]),+ $(,)?) => {
        #[derive(Clone, Serialize, Deserialize)]
        #[serde(default)]
        pub(crate) struct ConsoleText {
            $(pub(crate) $field: String,)+
        }

        impl ConsoleText {
            pub(super) fn builtin(code: &str) -> Self {
                let index = match code {
                    "ru" => 1, "zh" => 2, "es" => 3, "de" => 4, "fr" => 5, _ => 0,
                };
                Self {
                    $($field: [$($message),+][index].into(),)+
                }
            }
        }

        impl Default for ConsoleText {
            fn default() -> Self {
                Self::builtin("en")
            }
        }
    };
}

console_text! {
    usage: ["Usage", "Использование", "用法", "Uso", "Verwendung", "Utilisation"],
    error: ["Error", "Ошибка", "错误", "Error", "Fehler", "Erreur"],
    stopping: ["Stopping the broker", "Брокер останавливается", "正在停止代理", "Deteniendo el bróker", "Broker wird gestoppt", "Arrêt du courtier en cours"],
    restarted: ["Broker restarted", "Брокер перезапущен", "代理已重启", "Bróker reiniciado", "Broker neu gestartet", "Courtier redémarré"],
    shutting_down: ["Shutting down", "Завершение работы", "正在关闭", "Cerrando", "Wird beendet", "Arrêt en cours"],
    keys: ["Keys", "Ключи", "配置项", "Claves", "Schlüssel", "Clés"],
    builtin_languages: ["built-in", "встроенные", "内置", "integrados", "integriert", "intégrées"],
    unknown_key: ["Unknown key '{}'. Enter 'get' to list keys.", "Неизвестный ключ '{}'. Введите 'get' для списка.", "未知配置项“{}”。输入 'get' 查看列表。", "Clave desconocida «{}». Escribe 'get' para ver la lista.", "Unbekannter Schlüssel „{}“. 'get' zeigt die Liste.", "Clé inconnue « {} ». Saisissez 'get' pour afficher la liste."],
    expected: ["Expected: {}", "Ожидается: {}", "应输入：{}", "Se esperaba: {}", "Erwartet: {}", "Valeur attendue : {}"],
    apply_setting: ["use restart to apply or save to persist", "для применения: restart, для сохранения: save", "使用 restart 应用，使用 save 保存", "usa restart para aplicar o save para guardar", "restart übernimmt die Änderung, save speichert sie", "restart applique la modification et save l’enregistre"],
    user_exists: ["User '{}' already exists", "Пользователь '{}' уже существует", "用户“{}”已存在", "El usuario «{}» ya existe", "Benutzer „{}“ existiert bereits", "L’utilisateur « {} » existe déjà"],
    user_missing: ["User '{}' not found", "Пользователь '{}' не найден", "未找到用户“{}”", "Usuario «{}» no encontrado", "Benutzer „{}“ nicht gefunden", "Utilisateur « {} » introuvable"],
    user_added: ["Added user '{}'", "Добавлен пользователь '{}'", "已添加用户“{}”", "Se añadió el usuario «{}»", "Benutzer „{}“ hinzugefügt", "Utilisateur « {} » ajouté"],
    user_deleted: ["Deleted user '{}'", "Удалён пользователь '{}'", "已删除用户“{}”", "Se eliminó el usuario «{}»", "Benutzer „{}“ gelöscht", "Utilisateur « {} » supprimé"],
    user_hash_updated: ["Updated Argon2 hash for '{}'", "Argon2-хэш обновлён для '{}'", "已更新“{}”的 Argon2 哈希", "Se actualizó el hash Argon2 de «{}»", "Argon2-Hash für „{}“ aktualisiert", "Hachage Argon2 de « {} » mis à jour"],
    one_time_key: ["key (shown once)", "ключ (показывается один раз)", "密钥（仅显示一次）", "clave (se muestra una sola vez)", "Schlüssel (wird einmal angezeigt)", "clé (affichée une seule fois)"],
    users_imported: ["Users imported: {}", "Импортировано пользователей: {}", "已导入用户：{}", "Usuarios importados: {}", "Importierte Benutzer: {}", "Utilisateurs importés : {}"],
    users_exported: ["Users exported with Argon2 hashes: {}", "Выгружено пользователей (с Argon2-хэшами): {}", "已导出用户（含 Argon2 哈希）：{}", "Usuarios exportados con hashes Argon2: {}", "Exportierte Benutzer mit Argon2-Hashes: {}", "Utilisateurs exportés avec leurs hachages Argon2 : {}"],
    user_unknown_command: ["Unknown user subcommand '{}'", "Неизвестная подкоманда user '{}'", "未知的 user 子命令“{}”", "Subcomando de user desconocido «{}»", "Unbekannter user-Unterbefehl „{}“", "Sous-commande user inconnue « {} »"],
}

/// Replace the single argument slot without interpreting braces in its value.
pub(crate) fn message(template: &str, value: &str) -> String {
    template.replacen("{}", value, 1)
}
