use super::lounge::CastMessage;
use super::{CastPhase, CastPlayer, YoutubePlayer};
use crate::remote::{Stream, Track};
use crate::{Phase, Youtube};
use jarvis_home_common::Host;
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

fn stream(duration: f64) -> Stream {
    Stream {
        url: reqwest::Url::parse("https://example.invalid/stream").unwrap(),
        agent: "",
        client: "TEST",
        length: 1,
        duration,
        ready: Instant::now(),
        itag: 0,
        bitrate: 0,
        loudness_db: None,
        available_summary: String::new(),
    }
}

fn youtube() -> (Arc<Youtube>, PathBuf) {
    let dir = super::temp_dir("yt-bridge");
    std::fs::create_dir_all(&dir).unwrap();
    let host = Host::new(
        Arc::new(|method, _| {
            Box::pin(async move {
                match method.as_str() {
                    "config.get" | "config.set" => {
                        Err("Метод «config.get» недоступен плагину".into())
                    }
                    "music.state" | "music.play" => Ok(Value::Null),
                    _ => Ok(json!({})),
                }
            })
        }),
        dir.clone(),
    );
    (Arc::new(Youtube::new(host)), dir)
}

#[tokio::test]
async fn cast_player_state_maps_phases_and_counts() {
    let (yt, dir) = youtube();
    assert_eq!(yt.cast_player_state().phase, CastPhase::Idle);
    assert_eq!(yt.cast_player_state().index, None);
    {
        let mut state = yt.state.lock().unwrap();
        state.phase = Phase::Playing;
        state.track = Track {
            id: "dQw4w9WgXcQ".into(),
            title: "Title".into(),
            author: "Author".into(),
        };
        state.pos = 12.5;
        state.stream = Some(stream(180.0));
        state.queue = VecDeque::from([Track::from_id("kJQP7kiw5Fk".into())]);
        state.played = VecDeque::from([Track::from_id("aaaaaaaaaaa".into())]);
    }
    let mapped = yt.cast_player_state();
    assert_eq!(mapped.phase, CastPhase::Playing);
    assert_eq!(mapped.track_id, "dQw4w9WgXcQ");
    assert_eq!(mapped.title, "Title");
    assert_eq!(mapped.author, "Author");
    assert_eq!(mapped.pos, 12.5);
    assert_eq!(mapped.dur, 180.0);
    assert_eq!(mapped.queue_len, 1);
    assert_eq!(mapped.played_len, 1);
    assert_eq!(mapped.index, Some(1));

    let player = YoutubePlayer(Arc::downgrade(&yt));
    assert_eq!(CastPlayer::state(&player).phase, CastPhase::Playing);

    for (phase, expected) in [
        (Phase::Loading, CastPhase::Loading),
        (Phase::Buffering, CastPhase::Buffering),
        (Phase::Paused, CastPhase::Paused),
    ] {
        yt.state.lock().unwrap().phase = phase;
        assert_eq!(yt.cast_player_state().phase, expected);
    }
    yt.state.lock().unwrap().phase = Phase::Idle;
    let idle = yt.cast_player_state();
    assert_eq!(idle.phase, CastPhase::Idle);
    assert_eq!(idle.index, None);
    assert_eq!(idle.queue_len, 1);
    assert_eq!(idle.played_len, 1);
    yt.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cast_update_queue_and_play_layout() {
    let (yt, dir) = youtube();
    let tracks: Vec<Track> = ["aaaaaaaaaaa", "bbbbbbbbbbb", "ccccccccccc", "ddddddddddd"]
        .iter()
        .map(|id| Track::from_id((*id).into()))
        .collect();
    {
        let mut state = yt.state.lock().unwrap();
        state.phase = Phase::Playing;
        state.track = Track::from_id("bbbbbbbbbbb".into());
        state.played = VecDeque::from([Track::from_id("xxxxxxxxxxx".into())]);
        state.queue = VecDeque::from([Track::from_id("yyyyyyyyyyy".into())]);
    }
    yt.cast_update_queue(tracks.clone()).unwrap();
    {
        let state = yt.state.lock().unwrap();
        assert_eq!(
            state.played.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            vec!["aaaaaaaaaaa"]
        );
        assert_eq!(
            state.queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            vec!["ccccccccccc", "ddddddddddd"]
        );
        assert_eq!(state.track.id, "bbbbbbbbbbb");
    }
    yt.cast_update_queue(vec![Track::from_id("zzzzzzzzzzz".into())])
        .unwrap();
    {
        let state = yt.state.lock().unwrap();
        assert_eq!(state.played.len(), 1);
        assert_eq!(state.queue.len(), 2);
    }

    let (played, first, queue) = Youtube::cast_play_layout(&tracks, 1).unwrap();
    assert_eq!(
        played.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        vec!["aaaaaaaaaaa"]
    );
    assert_eq!(first.id, "bbbbbbbbbbb");
    assert_eq!(
        queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        vec!["ccccccccccc", "ddddddddddd"]
    );
    assert!(Youtube::cast_play_layout(&tracks, 4).is_err());
    assert!(Youtube::cast_play_layout(&[], 0).is_err());
    assert_eq!(
        yt.cast_play(tracks.clone(), 9, 0.0).await.unwrap_err(),
        "Трек не найден в списке"
    );

    let many: Vec<Track> = (0..105)
        .map(|index| Track::from_id(format!("id{index}")))
        .collect();
    let (played, first, queue) = Youtube::cast_play_layout(&many, 0).unwrap();
    assert!(played.is_empty());
    assert_eq!(first.id, "id0");
    assert_eq!(queue.len(), 99);
    assert_eq!(queue[0].id, "id1");

    yt.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cast_pause_resume_stop_seek_and_next_offline() {
    let (yt, dir) = youtube();
    assert_eq!(yt.cast_resume().await.unwrap_err(), "Сейчас ничего не играет");
    assert_eq!(yt.cast_seek(10.0).await.unwrap_err(), "Сейчас ничего не играет");
    yt.cast_pause().await.unwrap();
    yt.cast_stop_playback().await.unwrap();
    {
        let mut state = yt.state.lock().unwrap();
        state.phase = Phase::Playing;
        state.track = Track::from_id("dQw4w9WgXcQ".into());
        state.stream = Some(stream(120.0));
        state.pos = 10.0;
    }
    yt.cast_resume().await.unwrap();
    assert!(matches!(yt.state.lock().unwrap().phase, Phase::Playing));
    yt.cast_pause().await.unwrap();
    {
        let state = yt.state.lock().unwrap();
        assert!(matches!(state.phase, Phase::Paused));
        assert_eq!(state.pos, 10.0);
    }
    yt.cast_stop_playback().await.unwrap();
    {
        let state = yt.state.lock().unwrap();
        assert!(matches!(state.phase, Phase::Idle));
        assert_eq!(state.track.id, "");
    }
    assert_eq!(yt.cast_next().await.unwrap_err(), "В очереди ничего нет");
    assert_eq!(yt.cast_prev().await.unwrap_err(), "Предыдущего трека нет");
    yt.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn local_user_command_clears_cast_driven() {
    let (yt, dir) = youtube();
    let session = yt.cast().session();
    session
        .handle(CastMessage {
            aid: 0,
            name: "play".into(),
            payload: None,
        })
        .await;
    assert!(session.cast_driven());
    yt.command("state", &Value::Null).await.unwrap();
    assert!(session.cast_driven());
    assert_eq!(yt.command("pause", &Value::Null).await.unwrap(), false);
    assert!(!session.cast_driven());
    session
        .handle(CastMessage {
            aid: 0,
            name: "play".into(),
            payload: None,
        })
        .await;
    assert!(session.cast_driven());
    tokio::time::sleep(Duration::from_millis(20)).await;
    yt.command("stop", &Value::Null).await.unwrap();
    assert!(!session.cast_driven());
    yt.stop().await;
    let _ = std::fs::remove_dir_all(&dir);
}
