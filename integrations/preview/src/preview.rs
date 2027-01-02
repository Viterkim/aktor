use aktor::*;

pub struct Picture {
    pub text: String,
    pub pixels: Vec<u8>,
}

pub fn preview(mut text: AktorLatestReader<String>, mut pictures: AktorLatestWriter<Picture>) {
    while let AktorWait::Ready(text) = text.wait() {
        let pixels = render(&text, 64);
        pictures.send(Picture { text, pixels });
    }
}

pub fn render(text: &str, size: usize) -> Vec<u8> {
    let letters = text.bytes().chain([0]).cycle();
    letters.take(size * size).collect()
}
