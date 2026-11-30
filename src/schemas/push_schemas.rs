// push_schemas.rs
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

/// How many minutes before an event the campus-wide reminder is sent.
pub const REMINDER_LEAD_MINUTES: i64 = 10;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct PushDevice {
    pub id: Uuid,
    pub user_email: String,
    pub fcm_token: String,
    pub platform: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct EventPushJob {
    pub id: Uuid,
    pub event_id: Uuid,
    pub fcm_token: String,
    pub user_email: String,
    pub title: String,
    pub body: String,
    pub scheduled_at: DateTime<Utc>,
    pub status: String, // pending | sent | failed | cancelled
    pub attempts: i32,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct BroadcastPushJob {
    pub id: Uuid,
    pub announcement_id: Uuid,
    pub fcm_token: String,
    pub user_email: String,
    pub title: String,
    pub body: String,
    pub status: String, // pending | sent | failed
    pub attempts: i32,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Lightweight job shape used by the worker (both event reminders and announcements).
#[derive(Debug, Clone)]
pub struct PushJob {
    pub id: Uuid,
    pub kind: String, // "event" | "announcement"
    pub fcm_token: String,
    pub title: String,
    pub body: String,
    pub data: serde_json::Value,
}

// ---------------------------------------------------------------------------
// Device registration
// ---------------------------------------------------------------------------

pub async fn upsert_push_device(
    pool: &PgPool,
    user_email: &str,
    fcm_token: &str,
    platform: Option<&str>,
) -> Result<PushDevice, sqlx::Error> {
    let row = sqlx::query_as::<_, PushDevice>(
        r#"
        INSERT INTO push_devices (id, user_email, fcm_token, platform, created_at, updated_at)
        VALUES ($1, $2, $3, $4, NOW(), NOW())
        ON CONFLICT (fcm_token) DO UPDATE
            SET user_email = EXCLUDED.user_email,
                platform   = COALESCE(EXCLUDED.platform, push_devices.platform),
                updated_at = NOW()
        RETURNING *
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(user_email)
    .bind(fcm_token)
    .bind(platform)
    .fetch_one(pool)
    .await?;
    Ok(row)
}

pub async fn delete_push_device(pool: &PgPool, fcm_token: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM push_devices WHERE fcm_token = $1")
        .bind(fcm_token)
        .execute(pool)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Campus-wide event reminder fan-out
// ---------------------------------------------------------------------------

/// Enqueue a 10-minute reminder for every registered device when an event is created/approved.
/// Uses CROSS JOIN so every opted-in device receives the notification (not only the submitter).
pub async fn enqueue_event_reminders(
    pool: &PgPool,
    event_id: Uuid,
    event_title: &str,
    event_start: DateTime<Utc>,
) -> Result<u64, sqlx::Error> {
    let scheduled_at = event_start - Duration::minutes(REMINDER_LEAD_MINUTES);
    // Skip if the reminder time is already in the past
    if scheduled_at <= Utc::now() {
        return Ok(0);
    }

    let title = "Campus event starting soon".to_string();
    let body = format!("{} starts in {} minutes", event_title, REMINDER_LEAD_MINUTES);

    let result = sqlx::query(
        r#"
        INSERT INTO event_push_jobs (
            id, event_id, fcm_token, user_email, title, body,
            scheduled_at, status, attempts, created_at, updated_at
        )
        SELECT
            gen_random_uuid(),
            $1,
            d.fcm_token,
            d.user_email,
            $2,
            $3,
            $4,
            'pending',
            0,
            NOW(),
            NOW()
        FROM push_devices d
        ON CONFLICT DO NOTHING
        "#,
    )
    .bind(event_id)
    .bind(&title)
    .bind(&body)
    .bind(scheduled_at)
    .execute(pool)
    .await?;

    Ok(result.rows_affected())
}

/// Cancel pending jobs for an event (e.g. event cancelled / time changed).
pub async fn cancel_event_jobs(pool: &PgPool, event_id: Uuid) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        r#"
        UPDATE event_push_jobs
        SET status = 'cancelled', updated_at = NOW()
        WHERE event_id = $1 AND status = 'pending'
        "#,
    )
    .bind(event_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

// ---------------------------------------------------------------------------
// Announcement broadcast
// ---------------------------------------------------------------------------

/// Fan-out a new announcement to every registered device.
pub async fn enqueue_announcement(
    pool: &PgPool,
    announcement_id: Uuid,
    title: &str,
    body: &str,
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query(
        r#"
        INSERT INTO broadcast_push_jobs (
            id, announcement_id, fcm_token, user_email, title, body,
            status, attempts, created_at, updated_at
        )
        SELECT
            gen_random_uuid(),
            $1,
            d.fcm_token,
            d.user_email,
            $2,
            $3,
            'pending',
            0,
            NOW(),
            NOW()
        FROM push_devices d
        ON CONFLICT DO NOTHING
        "#,
    )
    .bind(announcement_id)
    .bind(title)
    .bind(body)
    .execute(pool)
    .await?;

    Ok(result.rows_affected())
}

// ---------------------------------------------------------------------------
// Worker helpers – due jobs
// ---------------------------------------------------------------------------

/// Fetch due event reminder jobs.
pub async fn due_event_jobs(pool: &PgPool, limit: i64) -> Result<Vec<EventPushJob>, sqlx::Error> {
    sqlx::query_as::<_, EventPushJob>(
        r#"
        SELECT *
        FROM event_push_jobs
        WHERE status = 'pending'
          AND scheduled_at <= NOW()
        ORDER BY scheduled_at
        LIMIT $1
        FOR UPDATE SKIP LOCKED
        "#,
    )
    .bind(limit)
    .fetch_all(pool)
    .await
}

/// Fetch pending announcement jobs.
pub async fn due_broadcast_jobs(
    pool: &PgPool,
    limit: i64,
) -> Result<Vec<BroadcastPushJob>, sqlx::Error> {
    sqlx::query_as::<_, BroadcastPushJob>(
        r#"
        SELECT *
        FROM broadcast_push_jobs
        WHERE status = 'pending'
        ORDER BY created_at
        LIMIT $1
        FOR UPDATE SKIP LOCKED
        "#,
    )
    .bind(limit)
    .fetch_all(pool)
    .await
}

pub async fn mark_job_sent(pool: &PgPool, job_id: Uuid, is_broadcast: bool) -> Result<(), sqlx::Error> {
    let table = if is_broadcast {
        "broadcast_push_jobs"
    } else {
        "event_push_jobs"
    };
    let q = format!(
        "UPDATE {} SET status = 'sent', updated_at = NOW() WHERE id = $1",
        table
    );
    sqlx::query(&q).bind(job_id).execute(pool).await?;
    Ok(())
}

pub async fn mark_job_failed(
    pool: &PgPool,
    job_id: Uuid,
    error: &str,
    is_broadcast: bool,
) -> Result<(), sqlx::Error> {
    let table = if is_broadcast {
        "broadcast_push_jobs"
    } else {
        "event_push_jobs"
    };
    let q = format!(
        r#"
        UPDATE {}
        SET status = CASE WHEN attempts + 1 >= 5 THEN 'failed' ELSE 'pending' END,
            attempts = attempts + 1,
            last_error = $2,
            updated_at = NOW()
        WHERE id = $1
        "#,
        table
    );
    sqlx::query(&q)
        .bind(job_id)
        .bind(error)
        .execute(pool)
        .await?;
    Ok(())
}
