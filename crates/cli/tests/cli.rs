use assert_cmd::Command;
use predicates::prelude::*;
use serde_json::{Value, json};
use wiremock::matchers::{body_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// The CLI is blocking, so run it off the runtime thread that serves wiremock.
async fn run(api: &str, args: &[&str]) -> assert_cmd::assert::Assert {
    let api = api.to_string();
    let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    tokio::task::spawn_blocking(move || {
        Command::cargo_bin("minirds")
            .unwrap()
            .env_remove("MINIRDS_API")
            .arg("--api")
            .arg(api)
            .args(args)
            .assert()
    })
    .await
    .unwrap()
}

fn view(name: &str, phase: Value, port: Value) -> Value {
    json!({
        "name": name, "replicas": 2, "mode": "async", "restore": null,
        "deleting": false, "phase": phase, "writer_port": port
    })
}

#[tokio::test]
async fn create_posts_expected_body() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/clusters"))
        .and(body_json(
            json!({"name":"orders","replicas":2,"mode":"sync"}),
        ))
        .respond_with(ResponseTemplate::new(202).set_body_json(view(
            "orders",
            json!("creating"),
            Value::Null,
        )))
        .expect(1)
        .mount(&server)
        .await;
    run(&server.uri(), &["create", "orders", "--sync"])
        .await
        .success()
        .stdout("created orders (phase creating)\n");

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/clusters"))
        .and(body_json(
            json!({"name":"orders","replicas":2,"mode":"async"}),
        ))
        .respond_with(ResponseTemplate::new(202).set_body_json(view(
            "orders",
            Value::Null,
            Value::Null,
        )))
        .expect(1)
        .mount(&server)
        .await;
    run(&server.uri(), &["create", "orders"])
        .await
        .success()
        .stdout("created orders (phase -)\n");
}

#[tokio::test]
async fn create_default_replicas_is_2() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/clusters"))
        .respond_with(ResponseTemplate::new(202).set_body_json(view(
            "orders",
            json!("creating"),
            Value::Null,
        )))
        .mount(&server)
        .await;
    run(&server.uri(), &["create", "orders"]).await.success();
    let reqs = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&reqs[0].body).unwrap();
    assert_eq!(body["replicas"], 2);
}

#[tokio::test]
async fn conflict_exits_1_with_message() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/clusters"))
        .respond_with(ResponseTemplate::new(409).set_body_json(
            json!({"error": "cluster \"orders\" already exists with a different spec"}),
        ))
        .mount(&server)
        .await;
    run(&server.uri(), &["create", "orders"])
        .await
        .code(1)
        .stderr(predicate::str::contains("error: HTTP 409:"))
        .stderr(predicate::str::contains("already exists"));
}

#[tokio::test]
async fn list_prints_rows() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/clusters"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            view("orders", json!("available"), json!(5500)),
            view("billing", Value::Null, Value::Null),
        ])))
        .mount(&server)
        .await;
    run(&server.uri(), &["list"]).await.success().stdout(
        "NAME     PHASE      REPLICAS  MODE   WRITER\n\
         orders   available  2         async  localhost:5500\n\
         billing  -          2         async  -\n",
    );
}

#[tokio::test]
async fn list_empty_prints_header_only() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/clusters"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&server)
        .await;
    run(&server.uri(), &["list"])
        .await
        .success()
        .stdout("NAME  PHASE  REPLICAS  MODE  WRITER\n");
}

#[tokio::test]
async fn get_prints_fields() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/clusters/orders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(view(
            "orders",
            json!("available"),
            json!(5500),
        )))
        .mount(&server)
        .await;
    run(&server.uri(), &["get", "orders"]).await.success().stdout(
        "name: orders\nphase: available\nreplicas: 2\nmode: async\ndeleting: false\nwriter endpoint: localhost:5500\n",
    );
}

#[tokio::test]
async fn get_404_exits_1() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/clusters/orders"))
        .respond_with(
            ResponseTemplate::new(404).set_body_json(json!({"error": "cluster not found"})),
        )
        .mount(&server)
        .await;
    run(&server.uri(), &["get", "orders"])
        .await
        .code(1)
        .stderr(predicate::str::contains("error: HTTP 404:"))
        .stderr(predicate::str::contains("cluster not found"));
}

#[tokio::test]
async fn status_is_alias_of_get() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/clusters/orders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(view(
            "orders",
            json!("available"),
            json!(5500),
        )))
        .expect(1)
        .mount(&server)
        .await;
    run(&server.uri(), &["status", "orders"])
        .await
        .success()
        .stdout(predicate::str::contains("name: orders\n"));
}

#[tokio::test]
async fn invalid_name_sends_nothing() {
    let server = MockServer::start().await;
    for args in [
        ["create", "Bad_Name"],
        ["get", "Bad_Name"],
        ["delete", "Bad_Name"],
    ] {
        run(&server.uri(), &args)
            .await
            .code(1)
            .stderr(predicate::str::contains("invalid cluster name"));
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn unreachable_api_exits_1() {
    // Port 1 on localhost refuses connections.
    run("http://127.0.0.1:1", &["list"])
        .await
        .code(1)
        .stderr(predicate::str::contains(
            "cannot reach the controller at http://127.0.0.1:1",
        ));
}

#[tokio::test]
async fn delete_calls_delete() {
    let server = MockServer::start().await;
    Mock::given(method("DELETE"))
        .and(path("/clusters/orders"))
        .respond_with(ResponseTemplate::new(202).set_body_json(view(
            "orders",
            json!("deleting"),
            Value::Null,
        )))
        .expect(1)
        .mount(&server)
        .await;
    run(&server.uri(), &["delete", "orders"])
        .await
        .success()
        .stdout("deleting orders\n");
}

#[tokio::test]
async fn backup_posts_and_prints_time() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/clusters/orders/backups"))
        .respond_with(
            ResponseTemplate::new(202)
                .set_body_json(json!({"requested_at": "2026-12-09T10:00:00Z"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    run(&server.uri(), &["backup", "orders"])
        .await
        .success()
        .stdout("backup requested for orders at 2026-12-09T10:00:00Z\n");
}

#[tokio::test]
async fn backups_prints_rows_oldest_first() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/clusters/orders/backups"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"name": "base_1", "finish_time": "2026-12-09T08:00:00Z"},
            {"name": "base_22", "finish_time": "2026-12-09T09:30:00Z"},
        ])))
        .mount(&server)
        .await;
    run(&server.uri(), &["backups", "orders"])
        .await
        .success()
        .stdout(
            "NAME     FINISHED\n\
         base_1   2026-12-09T08:00:00Z\n\
         base_22  2026-12-09T09:30:00Z\n",
        );
}

#[tokio::test]
async fn backups_empty_prints_header_only() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/clusters/orders/backups"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .mount(&server)
        .await;
    run(&server.uri(), &["backups", "orders"])
        .await
        .success()
        .stdout("NAME  FINISHED\n");
}

#[tokio::test]
async fn restore_sends_target_time() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/clusters"))
        .and(body_json(json!({
            "name": "copy", "replicas": 1, "mode": "sync",
            "restore": {"from_cluster": "orders", "target_time": "2026-12-09T03:00:00Z"}
        })))
        .respond_with(ResponseTemplate::new(202).set_body_json(view(
            "copy",
            json!("creating"),
            Value::Null,
        )))
        .expect(1)
        .mount(&server)
        .await;
    run(
        &server.uri(),
        &[
            "restore",
            "copy",
            "--from",
            "orders",
            "--at",
            "2026-12-09T10:00:00+07:00",
            "--replicas",
            "1",
            "--sync",
        ],
    )
    .await
    .success()
    .stdout("restoring copy from orders (to 2026-12-09T03:00:00Z) (phase creating)\n");
}

#[tokio::test]
async fn restore_without_at_sends_null_target() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/clusters"))
        .and(body_json(json!({
            "name": "copy", "replicas": 2, "mode": "async",
            "restore": {"from_cluster": "orders", "target_time": null}
        })))
        .respond_with(ResponseTemplate::new(202).set_body_json(view(
            "copy",
            json!("creating"),
            Value::Null,
        )))
        .expect(1)
        .mount(&server)
        .await;
    run(&server.uri(), &["restore", "copy", "--from", "orders"])
        .await
        .success()
        .stdout("restoring copy from orders (to latest) (phase creating)\n");
}

#[tokio::test]
async fn restore_bad_at_sends_nothing() {
    let server = MockServer::start().await;
    run(
        &server.uri(),
        &["restore", "copy", "--from", "orders", "--at", "yesterday"],
    )
    .await
    .code(1)
    .stderr(predicate::str::contains("invalid --at"));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn restore_from_itself_sends_nothing() {
    let server = MockServer::start().await;
    run(&server.uri(), &["restore", "orders", "--from", "orders"])
        .await
        .code(1)
        .stderr(predicate::str::contains("from itself"));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn backup_404_exits_1() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/clusters/orders/backups"))
        .respond_with(ResponseTemplate::new(404).set_body_string("cluster not found"))
        .mount(&server)
        .await;
    run(&server.uri(), &["backup", "orders"])
        .await
        .code(1)
        .stderr("error: HTTP 404: cluster not found\n");
}

#[tokio::test]
async fn scale_sends_patch() {
    let server = MockServer::start().await;
    let mut v = view("orders", json!("available"), json!(6500));
    v["replicas"] = json!(3);
    Mock::given(method("PATCH"))
        .and(path("/clusters/orders"))
        .and(body_json(json!({"replicas": 3})))
        .respond_with(ResponseTemplate::new(202).set_body_json(v))
        .expect(1)
        .mount(&server)
        .await;
    run(&server.uri(), &["scale", "orders", "--replicas", "3"])
        .await
        .success()
        .stdout("scaling orders to 3 replicas (phase available)\n");
}

#[tokio::test]
async fn scale_409_exits_1() {
    let server = MockServer::start().await;
    Mock::given(method("PATCH"))
        .and(path("/clusters/orders"))
        .respond_with(ResponseTemplate::new(409).set_body_json(
            json!({"error": "cluster is still being created; wait until available"}),
        ))
        .mount(&server)
        .await;
    run(&server.uri(), &["scale", "orders", "--replicas", "1"])
        .await
        .code(1)
        .stderr(predicate::str::contains("error: HTTP 409:"))
        .stderr(predicate::str::contains("wait until available"));
    // The name is checked locally.
    run(&server.uri(), &["scale", "Bad_Name", "--replicas", "1"])
        .await
        .code(1)
        .stderr(predicate::str::contains("invalid cluster name"));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
