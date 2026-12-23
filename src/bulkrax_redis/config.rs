use serde::{Serialize};
use hex;
use rand::{self, Rng};
use anyhow::{anyhow, Result};
use chrono::{Local, Utc};

#[derive(Debug)]
pub struct RedisConfig {
    host: String,
    port: String,
    password: String,
}

impl RedisConfig {

    pub fn new(host: &str, port: &str, password: &str) -> Self {
        Self {
            host: host.to_owned(),
            port: port.to_owned(),
            password: password.to_owned(),
        }
    }

    pub fn to_url(&self) -> String {
        let Self {host, port, password} = self;
        format!("redis://:{password}@{host}:{port}")
    }
}

#[derive(Serialize)]
pub struct JobQueueCommand {
    class: String,
    queue: String,
    args: Vec<Option<String>>,
    retry: bool,
    jid: String,
    created_at: i64,
    enqueued_at: i64,
}

#[derive(Debug)]
pub struct ImportFileInfo {
    pub path_to_file: String,
    pub user_email: String,
    pub admin_set: Option<String>,
}

#[derive(Debug)]
pub struct JobCommandConfiguration {
    pub class: String,
    pub queue: String,
    pub staged_file: ImportFileInfo,
    pub retry: bool,
}

impl ImportFileInfo {

    pub fn verify(&self) -> Result<()> {
        if (self.path_to_file == "") || (self.user_email == "") {
            Err(anyhow!("Missing required configuration: {:?}. Each job must specify an admin user's email address and the path to a file for upload.", self))
        } else {
            Ok(())
        }
    }
}

impl JobCommandConfiguration {
    pub fn verify(&self) -> Result<()> {
        self.staged_file.verify()?;
        if (self.class == "") || (self.queue == "") {
            Err(anyhow!("Missing required configuration: {:?}. Each job must specify the Sidekiq queue and job class name.", self))
        } else {
            Ok(())
        }
    }
}

impl JobQueueCommand {
    fn new_job_id() -> String {
        let mut bytes = [0; 6];
        rand::rng().fill_bytes(&mut bytes);
        hex::encode(bytes)
    }

    pub fn new(config: JobCommandConfiguration) -> Result<Self> {
        config.verify()?;
        let dt = Utc::now();
        let timestamp: i64 = dt.timestamp();
        Ok(
            Self {
                class: config.class,
                queue: config.queue,
                args: vec![Some(config.staged_file.path_to_file),
                        Some(config.staged_file.user_email),
                        config.staged_file.admin_set,
                ],
                retry: config.retry,
                jid: JobQueueCommand::new_job_id(),
                created_at: timestamp,
                enqueued_at: timestamp,
            }
        )
    }

    pub fn to_json(&self) -> Result<String> {
        let json = serde_json::to_string(self)?;
        Ok(json)
    }

    pub fn queue(&self) -> &str {
        self.queue.as_str()
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_jid() {
        assert!(JobQueueCommand::new_job_id().len() == 12);
    }

    #[test]
    fn creates_command() {
        let config = JobCommandConfiguration {
          class: "SidekiqJobClass".to_owned(),
          queue: "queue:sidekiq".to_owned(),
          staged_file: ImportFileInfo {
              path_to_file: "/path/to/some-target-file.zip".to_owned(),
                user_email: "admin@example.com".to_owned(),
                admin_set: None,
          },
          retry: false,
        };
        let mut job_command = JobQueueCommand::new(config).unwrap();
        job_command.jid = "ae345bd3428".to_owned();
        job_command.created_at = 123456;
        job_command.enqueued_at = 678910;
        let job_command_json = job_command.to_json().unwrap();
        let expected_json = "{\"class\":\"SidekiqJobClass\",\"queue\":\"queue:sidekiq\",\"args\":[\"/path/to/some-target-file.zip\",\"admin@example.com\",null],\"retry\":false,\"jid\":\"ae345bd3428\",\"created_at\":123456,\"enqueued_at\":678910}";
        assert_eq!(job_command_json, expected_json);

    }
}
