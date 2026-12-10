use aws_sdk_s3::{Client};
use aws_config;
use std::path::PathBuf;
use anyhow::{anyhow, Result};
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use urlencoding::encode;


pub struct GetImportFileConfig {
    prefix: String,
    config: StageImportFileConfig
}

pub struct StageImportFileConfig {
    bucket: String,
    key: Option<String>,
    prefix: String,
    local_path: String,
}

impl GetImportFileConfig {
    pub fn new(bucket: &str, get_prefix: Option<&str>, stage_prefix: &str, local_path: &str) -> Self {
        let prefix = if let Some(p) = get_prefix {
            p
        } else {
            ""
        }.to_owned();
        Self {
            prefix: prefix,
            config: StageImportFileConfig {
                bucket: bucket.to_owned(),
                key: None,
                prefix: stage_prefix.to_owned(),
                local_path: local_path.to_owned(),
            }
        }
    }
}

pub async fn get_import_file_key(config: GetImportFileConfig, s3_client: &Client) -> Result<StageImportFileConfig> {

    let s3_objects = s3_client.list_objects_v2()
        .bucket(&config.config.bucket)
        .prefix(&config.prefix)
        .send()
        .await?;
    // ListObjectsV2Output.contents => Option<Vec<Object>>
    // Object.key => Option<String>
    // Take the last object returned, if it exists, and return the object's key if it ends with the .zip extension
    let first_key = s3_objects.contents.and_then( |mut objects|
        objects.pop()
    ).and_then(|object|
        object.key
    )
    .filter(|key|
        key.ends_with(".zip")
    );
    if let Some(key) = first_key {
        Ok(
            {
                let mut staged_config = config.config;
                staged_config.key = Some(key);
                staged_config
            }
        )
    } else {
        Err(anyhow!("Expected contents of {} at {} to contain only .zip files. No files found or non-zip file found.", config.config.bucket, config.prefix))
    }
}

pub async fn stage_import_file(config: StageImportFileConfig, s3_client: &Client) -> Result<()> {
    let key = config.key.as_ref().ok_or(anyhow!("No key found"))?;

    let mut s3_object = s3_client.get_object()
        .bucket(&config.bucket)
        .key(key)
        .send()
        .await?;
    let mut local_path_buf = PathBuf::from(&config.local_path);
    let key_buf = PathBuf::from(key);
    let key_file_name = key_buf.file_name()
        .ok_or(
            anyhow!("Invalid file name")
    )?;
    local_path_buf = local_path_buf.join(key_file_name);
    let mut file = File::create(&local_path_buf).await?;
    while let Some(bytes) = s3_object.body.try_next().await? {
        file.write_all(&bytes).await?;
    }
    let new_key = PathBuf::from(&config.prefix)
        .join(key_file_name)
        .into_string()
        .map_err(|err| anyhow!("Invalid string: {:?}", err))?;
    let source = PathBuf::from(&config.bucket)
        .join(key_buf)
        .into_string()
        .map_err(|err| anyhow!("Invalid string: {:?}", err))?;
    // TO DO: This will error if the object > 5 GB
    let s3_object_copy = s3_client.copy_object()
        .bucket(&config.bucket)
        .key(&new_key)
        .copy_source(&source)
        .send()
        .await?;
    let _ = s3_client.delete_object()
        .bucket(&config.bucket)
        .key(key)
        .send()
        .await?;
    Ok(())
}
