use er::*;

const KEPT: usize = 16;

pub struct FailedAttempts<E> {
    pub first: Vec<ErTree<E>>,
    pub more: Option<MoreTries>,
}
impl<E> FailedAttempts<E> {
    pub fn push(&mut self, error: ErTree<E>) {
        if self.first.len() < KEPT {
            self.first.push(error);
        } else {
            self.more.get_or_insert(MoreTries { left_out: 0 }).left_out += 1;
        }
    }
}
impl<E> Default for FailedAttempts<E> {
    fn default() -> Self {
        Self {
            first: Vec::new(),
            more: None,
        }
    }
}

#[derive(Er)]
pub struct MoreTries {
    pub left_out: usize,
}
