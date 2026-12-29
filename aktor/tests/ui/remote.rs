use aktor::aktor;

struct Value;

#[aktor(crate = aktor, remote)]
async fn read(_: &u32) -> Value {
    Value
}

#[aktor(crate = aktor, worker)]
async fn parse(_: &u32, text: String) -> Result<u32, std::num::ParseIntError> {
    text.parse()
}

struct Input;

#[aktor(crate = aktor, worker)]
async fn write(_: &u32, _: Input) {}
