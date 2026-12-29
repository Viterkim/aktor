use super::*;

#[derive(Clone)]
pub struct WeakKill {
    control: WeakControls,
    member: Member,
}
impl WeakKill {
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
        let app = self.control.lock().app();

        Self {
            control: app.unwrap_or_else(|| self.control.clone()),
            member: self.member,
        }
    }
}

shows! {
    [] WeakKill;
}
