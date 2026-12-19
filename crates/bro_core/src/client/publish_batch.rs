use crate::types::PublishOptions;
use bytes::Bytes;

/// Одна публикация в составе пакетной отправки.
///
/// Пакетный путь объединяет записи в транспорт только тогда, когда все элементы
/// используют `QoS` 0. Для `QoS` 1/2 клиент сохраняет обычную последовательную
/// обработку с подтверждениями.
#[derive(Debug, Clone)]
pub struct PublishBatchItem {
    topic: String,
    payload: Bytes,
    options: PublishOptions,
}

impl PublishBatchItem {
    /// Создаёт публикацию `QoS` 0 с настройками по умолчанию.
    #[must_use]
    pub fn new(topic: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            topic: topic.into(),
            payload: Bytes::from(payload.into()),
            options: PublishOptions::default(),
        }
    }

    /// Создаёт публикацию из разделяемого payload без копирования его байтов.
    #[must_use]
    pub fn new_shared(topic: impl Into<String>, payload: Bytes) -> Self {
        Self {
            topic: topic.into(),
            payload,
            options: PublishOptions::default(),
        }
    }

    /// Заменяет настройки публикации.
    #[must_use]
    pub fn with_options(mut self, options: PublishOptions) -> Self {
        self.options = options;
        self
    }

    pub(crate) fn options(&self) -> &PublishOptions {
        &self.options
    }

    pub(crate) fn estimated_encoded_size(&self) -> usize {
        self.topic
            .len()
            .saturating_add(self.payload.len())
            .saturating_add(16)
    }

    pub(crate) fn into_parts(self) -> (String, Bytes, PublishOptions) {
        (self.topic, self.payload, self.options)
    }
}
