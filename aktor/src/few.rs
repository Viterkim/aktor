use alloc::vec::Vec;

pub struct Few<T> {
    inline: [Option<T>; 2],
    rest: Vec<T>,
}
impl<T> Few<T> {
    pub fn push(&mut self, value: T) -> usize {
        for (index, slot) in self.inline.iter_mut().enumerate() {
            if slot.is_none() {
                *slot = Some(value);
                return index;
            }
        }

        self.rest.push(value);
        self.inline.len() + self.rest.len() - 1
    }

    #[cfg(aktor_shared_group)]
    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        let capacity = self.inline.len();
        match self.inline.get_mut(index) {
            Some(slot) => slot.as_mut(),
            None => self.rest.get_mut(index - capacity),
        }
    }

    #[cfg(aktor_stopping)]
    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.inline.iter_mut().flatten().chain(&mut self.rest)
    }

    pub fn take(&mut self) -> Self {
        core::mem::take(self)
    }

    #[cfg(aktor_stopping)]
    pub fn remove(&mut self, matches: impl Fn(&T) -> bool) -> Option<T> {
        for slot in &mut self.inline {
            if slot.as_ref().is_some_and(&matches) {
                return slot.take();
            }
        }

        let index = self.rest.iter().position(matches)?;
        Some(self.rest.swap_remove(index))
    }
}
impl<T> Default for Few<T> {
    fn default() -> Self {
        Self {
            inline: [None, None],
            rest: Vec::new(),
        }
    }
}
impl<T> IntoIterator for Few<T> {
    type Item = T;
    type IntoIter = core::iter::Chain<
        core::iter::Flatten<core::array::IntoIter<Option<T>, 2>>,
        alloc::vec::IntoIter<T>,
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.inline.into_iter().flatten().chain(self.rest)
    }
}
