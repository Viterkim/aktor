use crate::preview::Picture;
use aktor::*;

pub struct Window {
    pub typed: AktorLatestWriter<String>,
    pub newest: AktorLatestReader<Picture>,
    pub shown: Option<Picture>,
    pub worker: AktorWorkHandle,
}
impl Window {
    pub fn on_text(&mut self, text: &str) {
        self.typed.send(text.into());
    }

    pub fn on_frame(&mut self) {
        if let Some(picture) = self.newest.take() {
            println!("{} ({} pixels)", picture.text, picture.pixels.len());
            self.shown = Some(picture);
        }
    }

    pub fn shows(&self, text: &str) -> bool {
        self.shown.as_ref().is_some_and(|shown| shown.text == text)
    }
}
