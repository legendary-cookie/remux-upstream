use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use sqlx::SqlitePool;
use uuid::Uuid;

use super::{Media, MediaKind};

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ChannelPlayResult {
    pub media_id: Uuid,
    pub ok: bool,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub video_codec: Option<String>,
    pub reason: Option<String>,
    pub checked_at: NaiveDateTime,
    pub ok_count: i64,
    pub fail_count: i64,
}

pub enum ChannelPlayAttempt<'a> {
    Played {
        width: Option<i64>,
        height: Option<i64>,
        video_codec: Option<&'a str>,
    },
    Failed(ChannelPlayFailure),
}

#[derive(Debug, Clone, Copy, strum_macros::EnumString, strum_macros::Display)]
pub enum ChannelPlayFailure {
    #[strum(serialize = "no streams")]
    NoStreams,
    #[strum(serialize = "lookup failed")]
    LookupFailed,
    #[strum(serialize = "no stream info")]
    NoStreamInfo,
}

impl ChannelPlayResult {
    /// The guard lives in the upsert so failed stream lookups need no extra
    /// media lookup, and attempts for other kinds never create a result.
    pub async fn record(db: &SqlitePool, id: Uuid, attempt: ChannelPlayAttempt<'_>) {
        let (ok, width, height, codec, reason) = match attempt {
            ChannelPlayAttempt::Played {
                width,
                height,
                video_codec,
            } => (true, width, height, video_codec, None),
            ChannelPlayAttempt::Failed(reason) => {
                (false, None, None, None, Some(reason.to_string()))
            }
        };
        let result = sqlx::query(
            "INSERT INTO channel_play_results \
             (media_id, ok, width, height, video_codec, reason, checked_at, ok_count, fail_count) \
             SELECT id, ?, ?, ?, ?, ?, ?, ?, ? FROM media WHERE id = ? AND kind = 'tv_channel' \
             ON CONFLICT(media_id) DO UPDATE SET \
             ok = excluded.ok, width = excluded.width, height = excluded.height, \
             video_codec = excluded.video_codec, reason = excluded.reason, checked_at = excluded.checked_at, \
             ok_count = channel_play_results.ok_count + excluded.ok_count, \
             fail_count = channel_play_results.fail_count + excluded.fail_count",
        )
        .bind(ok).bind(width).bind(height).bind(codec).bind(reason)
        .bind(Utc::now().naive_utc()).bind(i64::from(ok)).bind(i64::from(!ok)).bind(id)
        .execute(db).await;
        if let Err(error) = result {
            tracing::warn!(%id, %error, "failed to record channel play result");
        }
    }

    /// JSON carries any number of ids in one parameter, keeping a whole
    /// channel list to one query even above SQLite's bind-variable limit.
    /// Decode parameter IDs so the media_id primary-key index stays usable.
    pub async fn preload(db: &SqlitePool, media: &mut [Media]) -> Result<()> {
        let ids: Vec<String> = media
            .iter()
            .filter(|m| m.kind == MediaKind::TvChannel)
            .map(|m| {
                m.id.simple()
                    .to_string()
            })
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let results = sqlx::query_as::<_, Self>(
            "SELECT * FROM channel_play_results WHERE media_id IN \
             (SELECT unhex(value) FROM json_each(?))",
        )
        .bind(serde_json::to_string(&ids)?)
        .fetch_all(db)
        .await?;
        let results: std::collections::HashMap<_, _> = results
            .into_iter()
            .map(|r| (r.media_id, r))
            .collect();
        for item in media
            .iter_mut()
            .filter(|m| m.kind == MediaKind::TvChannel)
        {
            item.play_result = results
                .get(&item.id)
                .cloned();
        }
        Ok(())
    }

    pub fn to_dto(&self) -> crate::api::ChannelPlayResultDto {
        crate::api::ChannelPlayResultDto {
            ok: self.ok,
            width: self.width,
            height: self.height,
            video_codec: self
                .video_codec
                .clone(),
            reason: self
                .reason
                .clone(),
            checked_at: self
                .checked_at
                .and_utc(),
            ok_count: self.ok_count,
            fail_count: self.fail_count,
        }
    }

    pub fn overview(&self, original: Option<&str>, now: NaiveDateTime) -> String {
        let minutes = (now - self.checked_at)
            .num_minutes()
            .max(0);
        let ago = match minutes {
            0 => "just now".to_string(),
            1..60 => format!("{minutes} min ago"),
            60..1440 => format!("{} h ago", minutes / 60),
            _ => format!("{} days ago", minutes / 1440),
        };
        let status = if self.ok {
            format!(
                "✅ Played{}",
                self.height
                    .map(|h| format!(" {h}p"))
                    .unwrap_or_default()
            )
        } else {
            format!(
                "❌ Didn't play{}",
                self.reason
                    .as_ref()
                    .map(|r| format!(" ({r})"))
                    .unwrap_or_default()
            )
        };
        let mut overview = format!("{status} · {ago}");
        if let Some(original) = original.filter(|s| !s.is_empty()) {
            overview.push('\n');
            overview.push_str(original);
        }
        overview
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn played() -> ChannelPlayResult {
        ChannelPlayResult {
            media_id: Uuid::new_v4(),
            ok: true,
            width: Some(1920),
            height: Some(1080),
            video_codec: Some("h264".into()),
            reason: None,
            checked_at: Utc::now().naive_utc(),
            ok_count: 1,
            fail_count: 0,
        }
    }

    #[tokio::test]
    async fn migration_and_preload_handle_more_than_sqlite_variable_limit() {
        let db = super::super::connect("sqlite::memory:", 100)
            .await
            .unwrap();
        super::super::migrate(&db)
            .await
            .unwrap();
        let mut channel = Media {
            kind: MediaKind::TvChannel,
            ..Default::default()
        };
        channel
            .save(&db)
            .await
            .unwrap();
        ChannelPlayResult::record(
            &db,
            channel.id,
            ChannelPlayAttempt::Played {
                width: None,
                height: None,
                video_codec: None,
            },
        )
        .await;
        let mut list: Vec<_> = (0..1100)
            .map(|_| Media {
                kind: MediaKind::TvChannel,
                ..Default::default()
            })
            .collect();
        list.push(channel);
        ChannelPlayResult::preload(&db, &mut list)
            .await
            .unwrap();
        assert!(
            list[..1100]
                .iter()
                .all(|m| m
                    .play_result
                    .is_none())
        );
        let result = list[1100]
            .play_result
            .as_ref()
            .unwrap();
        assert!(result.ok);
        assert_eq!(
            (
                result.width,
                result.height,
                result
                    .video_codec
                    .as_ref()
            ),
            (None, None, None)
        );
        Media::delete(&db, &list[1100].id)
            .await
            .unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM channel_play_results")
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(count, 0, "migration must cascade channel deletion");
    }

    #[test]
    fn overview_formats_status_and_retains_original() {
        let mut result = played();
        let now = result.checked_at;
        assert_eq!(
            result.overview(Some("Channel description"), now),
            "✅ Played 1080p · just now\nChannel description"
        );
        for height in [2160, 720, 480] {
            result.height = Some(height);
            assert_eq!(
                result.overview(None, now),
                format!("✅ Played {height}p · just now")
            );
        }
        result.height = None;
        assert_eq!(result.overview(None, now), "✅ Played · just now");
        result.ok = false;
        result.reason = Some("no streams".into());
        assert_eq!(
            result.overview(Some("Original"), now),
            "❌ Didn't play (no streams) · just now\nOriginal"
        );
        result.reason = None;
        assert_eq!(result.overview(None, now), "❌ Didn't play · just now");
    }

    #[test]
    fn overview_relative_time_buckets() {
        let result = played();
        for (seconds, expected) in [
            (-60, "just now"),
            (0, "just now"),
            (59, "just now"),
            (60, "1 min ago"),
            (12 * 60, "12 min ago"),
            (3599, "59 min ago"),
            (3600, "1 h ago"),
            (3 * 3600, "3 h ago"),
            (86399, "23 h ago"),
            (86400, "1 days ago"),
            (3 * 86400, "3 days ago"),
        ] {
            assert_eq!(
                result.overview(
                    None,
                    result.checked_at + chrono::Duration::seconds(seconds)
                ),
                format!("✅ Played 1080p · {expected}")
            );
        }
    }

    #[test]
    fn conversion_does_not_duplicate_or_mutate_overview() {
        let result = played();
        let mut media = Media {
            kind: MediaKind::TvChannel,
            description: super::super::NonEmptyString::try_new("Original").ok(),
            play_result: Some(result),
            ..Default::default()
        };
        let convert = |media| {
            crate::api::db_media_to_item(
                media,
                false,
                &super::super::Translations::none(),
            )
        };
        let first = convert(media.clone());
        let second = convert(media.clone());
        assert_eq!(first.overview, second.overview);
        assert_eq!(
            first
                .overview
                .unwrap()
                .matches("✅ Played")
                .count(),
            1
        );
        assert_eq!(
            media
                .description
                .as_ref()
                .unwrap()
                .as_str(),
            "Original"
        );
        media.kind = MediaKind::Movie;
        let movie = convert(media.clone());
        assert_eq!(
            movie
                .overview
                .as_deref(),
            Some("Original")
        );
        assert!(
            movie
                .remux
                .unwrap()
                .play_result
                .is_none()
        );
        media.kind = MediaKind::TvChannel;
        media.play_result = None;
        let untried = convert(media);
        assert_eq!(
            untried
                .overview
                .as_deref(),
            Some("Original")
        );
        assert!(
            untried
                .remux
                .unwrap()
                .play_result
                .is_none()
        );
    }
}
