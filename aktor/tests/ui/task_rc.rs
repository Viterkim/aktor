use aktor::*;
use std::rc::Rc;

async fn draw(app: AktorApp, setup: AktorTaskSetup<AktorTaskKind::Tokio>) {
    let body = async |_| {
        let brush = Rc::new(5);
        std::future::ready(()).await;
        println!("{brush}");
    };

    aktor_task(&app, setup, body, AktorToApp);
}
