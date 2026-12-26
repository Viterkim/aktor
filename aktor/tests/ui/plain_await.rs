use aktor::aktor;

async fn later() {}

#[aktor(crate = aktor)]
pub fn unhinted(_: &u32) -> u32 {
    later().await;
    7
}

#[aktor(crate = aktor)]
pub fn hinted(_: &u32) -> Result<u32, String> {
    later().await;
    Ok(7)
}
