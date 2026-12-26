use alloc::vec::Vec;

pub struct Few<T> {
    here: [Option<T>; 2],
    rest: Vec<T>,
}
impl<T> Few<T> {
    pub fn push(&mut self, value: T) -> usize {
        for (at, place) in self.here.iter_mut().enumerate() {
            if place.is_none() {
                *place = Some(value);
                return at;
            }
        }

        self.rest.push(value);
        self.here.len() + self.rest.len() - 1
    }

    #[cfg(aktor_shared_group)]
    pub fn get_mut(&mut self, at: usize) -> Option<&mut T> {
        let inline = self.here.len();
        match self.here.get_mut(at) {
            Some(place) => place.as_mut(),
            None => self.rest.get_mut(at - inline),
        }
    }

    #[cfg(aktor_stopping)]
    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.here.iter_mut().flatten().chain(&mut self.rest)
    }

    pub fn take(&mut self) -> Self {
        core::mem::take(self)
    }

    #[cfg(aktor_stopping)]
    pub fn remove(&mut self, is_it: impl Fn(&T) -> bool) -> Option<T> {
        for place in &mut self.here {
            if place.as_ref().is_some_and(&is_it) {
                return place.take();
            }
        }

        let at = self.rest.iter().position(is_it)?;
        Some(self.rest.swap_remove(at))
    }
}
impl<T> Default for Few<T> {
    fn default() -> Self {
        Self {
            here: [None, None],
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
        self.here.into_iter().flatten().chain(self.rest)
    }
}
