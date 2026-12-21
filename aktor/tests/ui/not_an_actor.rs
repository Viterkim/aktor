use aktor::*;

struct Database;

async fn boot(app: &AktorMainStarting) {
    drop(app.start(Database, ()).await);
}
