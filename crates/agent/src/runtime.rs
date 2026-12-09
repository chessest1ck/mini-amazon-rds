//! The Docker side of the agent: create, start, stop, remove and list the
//! Postgres containers that belong to this host. It does what you typed by
//! hand (`docker run`, `docker stop`, `docker rm`, `docker exec`).
//!
//! Every function is safe to repeat: stopping a stopped container or removing
//! a missing one is not an error.

use std::collections::HashMap;

use anyhow::{Context, Result};
use bollard::Docker;
use bollard::container::{
    Config, CreateContainerOptions, InspectContainerOptions, ListContainersOptions, LogOutput,
    RemoveContainerOptions, StartContainerOptions, StopContainerOptions,
};
use bollard::errors::Error as DockerError;
use bollard::exec::{CreateExecOptions, StartExecResults};
use bollard::models::{HostConfig, Mount, MountTypeEnum};
use bollard::volume::RemoveVolumeOptions;
use common::{ClusterId, HostId, InstanceId};
use futures_util::StreamExt;

pub const IMAGE: &str = "minirds/postgres:17";
pub const NETWORK: &str = "minirds";
const DATA_DIR: &str = "/var/lib/postgresql/data";

/// Everything needed to create one Postgres container.
#[derive(Clone, Debug, PartialEq)]
pub struct InstanceSpec {
    pub instance: InstanceId,
    pub cluster: ClusterId,
    pub host: HostId,
    /// "primary", "replica" or "restore" (becomes MINIRDS_ROLE).
    pub role_env: String,
    /// Extra environment variables, e.g. ("MINIRDS_UPSTREAM", "orders-0").
    pub env: Vec<(String, String)>,
}

/// The instance's own disk: "orders-1" -> "minirds-orders-1".
pub fn volume_name(i: &InstanceId) -> String {
    format!("minirds-{i}")
}

/// Cheap to clone: every clone talks to the same Docker.
#[derive(Clone)]
pub struct Runtime {
    docker: Docker,
}

impl Runtime {
    /// Talk to the Docker on this machine (the /var/run/docker.sock socket).
    pub fn connect_local() -> Result<Runtime> {
        let docker =
            Docker::connect_with_local_defaults().context("cannot reach Docker. Is it running?")?;
        Ok(Runtime { docker })
    }

    /// Make sure the container exists and is running.
    /// Missing -> create + start. Stopped -> start. Running -> nothing.
    pub async fn ensure_running(&self, s: &InstanceSpec) -> Result<()> {
        match self.state(&s.instance).await? {
            Some(true) => return Ok(()),
            Some(false) => {}
            None => self.create(s).await?,
        }
        match self
            .docker
            .start_container(&s.instance, None::<StartContainerOptions<String>>)
            .await
        {
            Ok(()) => Ok(()),
            Err(e) if is_status(&e, 304) => Ok(()), // 304 = already started
            Err(e) => Err(e).with_context(|| format!("start {}", s.instance)),
        }
    }

    /// `docker stop`. No error if it is already stopped or doesn't exist.
    pub async fn stop(&self, i: &InstanceId) -> Result<()> {
        match self
            .docker
            .stop_container(i, Some(StopContainerOptions { t: 10 }))
            .await
        {
            Ok(()) => Ok(()),
            Err(e) if is_status(&e, 304) || is_status(&e, 404) => Ok(()),
            Err(e) => Err(e).with_context(|| format!("stop {i}")),
        }
    }

    /// `docker rm -f`, and with `with_volume` also delete its disk.
    /// No error if either is already gone.
    pub async fn remove(&self, i: &InstanceId, with_volume: bool) -> Result<()> {
        let opts = RemoveContainerOptions {
            force: true,
            ..Default::default()
        };
        match self.docker.remove_container(i, Some(opts)).await {
            Ok(()) => {}
            Err(e) if is_status(&e, 404) => {}
            Err(e) => return Err(e).with_context(|| format!("remove {i}")),
        }
        if with_volume {
            match self
                .docker
                .remove_volume(&volume_name(i), None::<RemoveVolumeOptions>)
                .await
            {
                Ok(()) => {}
                Err(e) if is_status(&e, 404) => {}
                Err(e) => return Err(e).with_context(|| format!("remove volume of {i}")),
            }
        }
        Ok(())
    }

    /// The Postgres containers labelled with this host, and whether each is running.
    pub async fn list_local(&self, host: &HostId) -> Result<Vec<(InstanceId, bool)>> {
        let filters = HashMap::from([("label".to_string(), vec![format!("minirds.host={host}")])]);
        let opts = ListContainersOptions {
            all: true,
            filters,
            ..Default::default()
        };
        let containers = self.docker.list_containers(Some(opts)).await?;
        Ok(containers
            .into_iter()
            .filter_map(|c| {
                let running = c.state.as_deref() == Some("running");
                let instance = c.labels?.get("minirds.instance")?.clone();
                Some((instance, running))
            })
            .collect())
    }

    /// `docker exec`: run a command inside the container.
    /// Returns (exit code, what it printed on stdout).
    pub async fn exec(&self, i: &InstanceId, cmd: &[&str]) -> Result<(i64, String)> {
        self.exec_as(i, None, cmd).await
    }

    /// `docker exec -u {user}`.
    pub async fn exec_as(
        &self,
        i: &InstanceId,
        user: Option<&str>,
        cmd: &[&str],
    ) -> Result<(i64, String)> {
        let created = self
            .docker
            .create_exec(
                i,
                CreateExecOptions {
                    cmd: Some(cmd.iter().map(|s| s.to_string()).collect()),
                    attach_stdout: Some(true),
                    attach_stderr: Some(true),
                    user: user.map(String::from),
                    ..Default::default()
                },
            )
            .await
            .with_context(|| format!("exec in {i}"))?;

        let mut stdout = String::new();
        if let StartExecResults::Attached { mut output, .. } =
            self.docker.start_exec(&created.id, None).await?
        {
            while let Some(chunk) = output.next().await {
                if let LogOutput::StdOut { message } = chunk? {
                    stdout.push_str(&String::from_utf8_lossy(&message));
                }
            }
        }
        let exit = self
            .docker
            .inspect_exec(&created.id)
            .await?
            .exit_code
            .unwrap_or(-1);
        Ok((exit, stdout))
    }

    /// Some(running?) if the container exists, None if it doesn't.
    async fn state(&self, i: &str) -> Result<Option<bool>> {
        match self
            .docker
            .inspect_container(i, None::<InspectContainerOptions>)
            .await
        {
            Ok(info) => Ok(Some(info.state.and_then(|s| s.running).unwrap_or(false))),
            Err(e) if is_status(&e, 404) => Ok(None),
            Err(e) => Err(e).with_context(|| format!("inspect {i}")),
        }
    }

    /// `docker create` with our labels, network and volume.
    async fn create(&self, s: &InstanceSpec) -> Result<()> {
        let mut env = vec![
            format!("MINIRDS_ROLE={}", s.role_env),
            format!("MINIRDS_INSTANCE={}", s.instance),
            "POSTGRES_PASSWORD=postgres".to_string(),
        ];
        env.extend(s.env.iter().map(|(k, v)| format!("{k}={v}")));

        let labels = HashMap::from([
            ("minirds.host".to_string(), s.host.clone()),
            ("minirds.cluster".to_string(), s.cluster.clone()),
            ("minirds.instance".to_string(), s.instance.clone()),
        ]);

        let disk = Mount {
            typ: Some(MountTypeEnum::VOLUME),
            source: Some(volume_name(&s.instance)),
            target: Some(DATA_DIR.to_string()),
            ..Default::default()
        };

        let config = Config {
            image: Some(IMAGE.to_string()),
            hostname: Some(s.instance.clone()),
            env: Some(env),
            labels: Some(labels),
            host_config: Some(HostConfig {
                network_mode: Some(NETWORK.to_string()),
                mounts: Some(vec![disk]),
                ..Default::default()
            }),
            ..Default::default()
        };

        let opts = CreateContainerOptions {
            name: s.instance.clone(),
            platform: None,
        };
        match self.docker.create_container(Some(opts), config).await {
            Ok(_) => Ok(()),
            Err(e) if is_status(&e, 409) => Ok(()), // 409 = someone just created it
            Err(e) => Err(e).with_context(|| format!("create {}", s.instance)),
        }
    }
}

/// Did Docker answer with this HTTP status code? (404 = not found, 304 = no change, 409 = conflict)
fn is_status(e: &DockerError, code: u16) -> bool {
    matches!(e, DockerError::DockerResponseServerError { status_code, .. } if *status_code == code)
}
