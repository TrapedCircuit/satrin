use serde::{Serialize, de::DeserializeOwned};

#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "datahub", derive(sqlx::FromRow))]
pub struct Notification<M: UserNotification> {
    pub id: String,
    pub user: String,
    pub message: M,
    pub created_at: i64,
    pub read_at: Option<i64>,
}

impl<M: UserNotification> Notification<M> {
    pub fn new(user: String, message: M) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            user,
            message,
            created_at: chrono::Utc::now().timestamp_millis(),
            read_at: None,
        }
    }

    pub fn mark_read(&mut self) {
        self.read_at = Some(chrono::Utc::now().timestamp_millis());
    }
}

pub trait UserNotification: Serialize + std::fmt::Debug + Clone + DeserializeOwned {
    fn to_user_message(&self) -> String;
}
