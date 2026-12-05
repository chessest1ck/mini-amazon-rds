//! Integration tests for the Docker runtime. They create real containers, so
//! they are #[ignore]d. Needs Docker running, the `minirds` network and the
//! minirds/postgres:17 image. Run with:
//!
//!   cargo test -p minirds-agent --test runtime_it -- --ignored
//!
//! Each test uses its own container names and cleans up after itself.

use minirds_agent::runtime::{InstanceSpec, Runtime};

fn spec(instance: &str, host: &str) -> InstanceSpec {
    InstanceSpec {
        instance: instance.into(),
        cluster: "rttest".into(),
        host: host.into(),
        role_env: "primary".into(),
        env: vec![],
    }
}

/// Is `instance` on `host`, and is it running? None = not there.
async fn running(rt: &Runtime, host: &str, instance: &str) -> Option<bool> {
    let list = rt.list_local(&host.to_string()).await.unwrap();
    list.into_iter()
        .find(|(i, _)| i == instance)
        .map(|(_, r)| r)
}

#[tokio::test]
#[ignore]
async fn ensure_running_is_idempotent() {
    let rt = Runtime::connect_local().unwrap();
    let s = spec("rttest-idem", "rt-host-idem");
    rt.remove(&s.instance, true).await.unwrap();

    rt.ensure_running(&s).await.unwrap();
    rt.ensure_running(&s).await.unwrap(); // second call: nothing changes

    let list = rt.list_local(&s.host).await.unwrap();
    assert_eq!(
        list,
        vec![(s.instance.clone(), true)],
        "exactly one container, running"
    );

    rt.remove(&s.instance, true).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn stop_then_ensure_restarts() {
    let rt = Runtime::connect_local().unwrap();
    let s = spec("rttest-restart", "rt-host-restart");
    rt.remove(&s.instance, true).await.unwrap();

    rt.ensure_running(&s).await.unwrap();
    rt.stop(&s.instance).await.unwrap();
    rt.stop(&s.instance).await.unwrap(); // stopping twice is fine
    assert_eq!(running(&rt, &s.host, &s.instance).await, Some(false));

    rt.ensure_running(&s).await.unwrap();
    assert_eq!(running(&rt, &s.host, &s.instance).await, Some(true));

    rt.remove(&s.instance, true).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn remove_absent_is_ok() {
    let rt = Runtime::connect_local().unwrap();
    rt.remove(&"rttest-never-existed".to_string(), true)
        .await
        .unwrap();
    rt.remove(&"rttest-never-existed".to_string(), true)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore]
async fn list_local_filters_by_host_label() {
    let rt = Runtime::connect_local().unwrap();
    let a = spec("rttest-a", "rt-host-a");
    let b = spec("rttest-b", "rt-host-b");
    for s in [&a, &b] {
        rt.remove(&s.instance, true).await.unwrap();
        rt.ensure_running(s).await.unwrap();
    }

    assert_eq!(running(&rt, "rt-host-a", "rttest-a").await, Some(true));
    assert_eq!(
        running(&rt, "rt-host-a", "rttest-b").await,
        None,
        "host a must not see host b's container"
    );

    for s in [&a, &b] {
        rt.remove(&s.instance, true).await.unwrap();
    }
}
