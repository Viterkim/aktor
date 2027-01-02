use crate::{preview::render, setup};
use aktor::*;

pub struct Exporter {
    pub made: u32,
}

pub struct Export {
    pub name: String,
    pub pixels: Vec<u8>,
}

#[aktor]
pub fn export(exporter: &mut Exporter, text: String) -> Export {
    exporter.made += 1;

    Export {
        name: format!("{text}-{}.raw", exporter.made),
        pixels: render(&text, 1024),
    }
}

pub fn exporter() -> impl AktorDefinition<Aktor<Exporter>> {
    AktorNew {
        name: "exporter".into(),
        kind: setup::ACTOR,
        start: AktorStart::Ready(async || Exporter { made: 0 }),
        end: (),
    }
}
