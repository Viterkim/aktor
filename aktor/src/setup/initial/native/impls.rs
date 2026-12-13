use super::Unread;
use crate::group::shutdown::contain_drop;

impl<R> Drop for Unread<R> {
    fn drop(&mut self) {
        if let Some(value) = self.value.take() {
            contain_drop(value, &self.kill, self.source.clone());
        }
    }
}
