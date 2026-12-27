/// A new random ID with a type prefix, such as `evt_3f6c2a9e...`.
pub fn new_id(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
}
