//! Cache-aside: ask Redis first, fall back to the database, and keep a copy for next time.

use crate::client::Client;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio_postgres::Error;

/// The longest an old answer can survive, for example when two people read and rename at once.
const LIFE: Duration = Duration::from_secs(60);

#[derive(Debug, PartialEq)]
pub enum From {
    Redis,
    Database,
}

/// Connects to `DATABASE_URL`, or to the laptop test database when it is not set.
pub async fn connect() -> Result<tokio_postgres::Client, Error> {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres@127.0.0.1:5433/postgres".into());
    let mut config: tokio_postgres::Config = url.parse()?;
    // Same variable psql uses, so the password stays out of the URL and the shell history.
    if let Ok(password) = std::env::var("PGPASSWORD") {
        config.password(password);
    }
    // shortcut: no TLS, fine on this machine or through an SSH tunnel, add TLS before connecting to a remote host directly.
    let (db, connection) = config.connect(tokio_postgres::NoTls).await?;
    tokio::spawn(connection);
    Ok(db)
}

pub struct Products {
    redis: Client,
    db: Arc<tokio_postgres::Client>,
    /// Starts every key, so two databases never see each other's copies.
    prefix: String,
    /// Database reads in progress. Whoever asks for the same product meanwhile shares the answer.
    loading: Mutex<HashMap<i32, Arc<OnceCell<Option<String>>>>>,
}

impl Products {
    pub async fn new(redis: Client, db: Arc<tokio_postgres::Client>) -> Result<Self, Error> {
        // Asked of the database itself, because its address changes with the tunnel's port
        // and its name alone can repeat on another server.
        let sql = "SELECT system_identifier || '/' || current_database() FROM pg_control_system()";
        let prefix = db.query_one(sql, &[]).await?.get(0);
        Ok(Products {
            redis,
            db,
            prefix,
            loading: Mutex::default(),
        })
    }

    fn key(&self, id: i32) -> String {
        format!("{}:product:{id}", self.prefix)
    }

    /// Returns the product's name and where it was found. The database is the truth,
    /// so a broken Redis only makes this slower.
    pub async fn name(&self, id: i32) -> Result<Option<(String, From)>, Error> {
        let cached = self.redis.get(&self.key(id)).await;
        // A Redis that just failed is not asked again, or a frozen one would cost two waits.
        let usable = cached.is_ok();
        match cached {
            Ok(Some(name)) => {
                let name = String::from_utf8_lossy(&name).into_owned();
                return Ok(Some((name, From::Redis)));
            }
            Ok(None) => {}
            Err(e) => eprintln!("redis skipped: {e}"),
        }

        let cell = self.loading.lock().unwrap().entry(id).or_default().clone();
        let load = || self.load(id, usable);
        let name = cell.get_or_try_init(load).await.cloned();
        // The first to finish removes it, so the next miss asks the database again.
        let mut loading = self.loading.lock().unwrap();
        if loading.get(&id).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
            loading.remove(&id);
        }
        Ok(name?.map(|name| (name, From::Database)))
    }

    async fn load(&self, id: i32, usable: bool) -> Result<Option<String>, Error> {
        let sql = "SELECT name FROM products WHERE id = $1";
        let Some(row) = self.db.query_opt(sql, &[&id]).await? else {
            return Ok(None);
        };
        let name: String = row.get(0);
        if usable
            && let Err(e) = self
                .redis
                .set_for(&self.key(id), name.as_bytes(), LIFE)
                .await
        {
            eprintln!("not cached: {e}");
        }
        Ok(Some(name))
    }

    /// Changes the database first, then drops the old copy. Returns false if there is no such product.
    pub async fn rename(&self, id: i32, name: &str) -> Result<bool, Error> {
        let sql = "UPDATE products SET name = $2 WHERE id = $1";
        let changed = self.db.execute(sql, &[&id, &name]).await? > 0;
        // A read that began before the change may hold the old name, so nobody new may join it.
        self.loading.lock().unwrap().remove(&id);
        if let Err(e) = self.redis.del(&self.key(id)).await {
            eprintln!("old copy may last up to {LIFE:?}: {e}");
        }
        Ok(changed)
    }
}
