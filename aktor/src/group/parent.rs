use super::*;

#[derive(Clone)]
pub struct WeakKill {
    control: WeakControls,
    member: Member,
}
impl WeakKill {
    #[cfg(aktor_browser_threads)]
    pub fn same_group(&self, other: &Self) -> bool {
        self.control.is(&other.control)
    }

    pub fn upgrade(&self) -> Option<AktorKillSwitch> {
        Some(AktorKillSwitch {
            control: self.control.upgrade()?,
            member: self.member,
        })
    }

    pub fn is_alive(&self) -> bool {
        self.control.is_alive()
    }
}

impl AktorKillSwitch {
    pub fn downgrade(&self) -> WeakKill {
        WeakKill {
            control: self.control.downgrade(),
            member: self.member,
        }
    }

    pub fn app(&self) -> Self {
        let mut control = self.control.clone();
        loop {
            let parent = control.lock().app();
            let Some(parent) = parent else {
                break;
            };
            control = parent;
        }

        Self {
            control,
            member: self.member,
        }
    }
}

shows! {
    [] WeakKill;
}
