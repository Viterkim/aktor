use aktor::*;

struct Database;

async fn start(app: &AktorApp) {
    drop(aktor_start(app, Database).await);
}
