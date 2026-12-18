pub(crate) mod mapping;
pub mod outbox;
pub mod unit_of_work;

#[cfg(test)]
mod tests;

pub use unit_of_work::PostgresUnitOfWork;

use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

pub async fn connect_and_migrate(database_url: &str) -> Result<PgPool, sqlx::Error> {
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(database_url)
        .await?;

    sqlx::migrate!("./migrations").run(&pool).await?;

    Ok(pool)
}
