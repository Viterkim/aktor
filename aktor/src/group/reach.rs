use super::Control;
use core::ops::Deref;
use std::sync::{Arc, Weak};

// With `Arc<Control>` rustc repeats the debug info for almost all of aktor in every module that uses it.
#[derive(Clone)]
pub struct Controls(Arc<dyn Reach>);

#[derive(Clone)]
pub struct WeakControls(Weak<dyn Reach>);

trait Reach: Send + Sync {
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

    pub fn is_alive(&self) -> bool {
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
