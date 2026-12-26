use super::{Control, telling::Unheard};
use core::ops::Deref;
use std::sync::{Arc, Weak};

/// An `Arc<Control>` behind a `dyn`. rustc writes debug info for everything a type leads to, once more in every module
/// of the user's crate, and from a `Control` that's all of aktor. It stops at the `dyn`.
#[derive(Clone)]
pub struct Controls(Arc<dyn Reach>);

#[derive(Clone)]
pub struct WeakControls(Weak<dyn Reach>);

trait Reach: Unheard {
    fn control(&self) -> &Control;
}
impl Reach for Control {
    fn control(&self) -> &Control {
        self
    }
}

impl Controls {
    pub fn new(control: Control) -> Self {
        Self(Arc::new(control))
    }

    pub fn downgrade(&self) -> WeakControls {
        WeakControls(Arc::downgrade(&self.0))
    }

    #[cfg(aktor_works)]
    pub fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn unheard(&self) -> Arc<dyn Unheard> {
        self.0.clone()
    }
}
impl Deref for Controls {
    type Target = Control;

    fn deref(&self) -> &Control {
        self.0.control()
    }
}
impl WeakControls {
    pub fn upgrade(&self) -> Option<Controls> {
        self.0.upgrade().map(Controls)
    }

    pub fn is_there(&self) -> bool {
        self.0.strong_count() > 0
    }
}
impl Default for WeakControls {
    fn default() -> Self {
        Self(Weak::<Control>::new())
    }
}

shows! {
    [] Controls;
    [] WeakControls;
}
