use aws_sdk_s3::{Client, operation::list_objects_v2::ListObjectsV2Output};
use aws_config;
use std::path::PathBuf;
use anyhow::{anyhow, Result};
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use urlencoding::encode;
use std::collections::HashMap;
// wrapper struct to implement functionality for manipulating strings that serve as object keys in the S3 client methods
#[derive(Debug)]
pub struct S3ObjectKey(String);

pub type LocalPathBuf = PathBuf; // used for writing import file to local fs

type StagedKey = S3ObjectKey; // target destination in S3 (for staged file)

type SourceKey = S3ObjectKey; // source destination in S3 of import file (for copying)

type DeleteKey = S3ObjectKey; // source destination in S3 of import file (for deletion)

pub type S3Metadata = Option<HashMap<String, String>>;

pub struct GetImportFileConfig {
    prefix: Option<String>,
    config: StageImportFileConfig
}
#[derive(Debug)]
pub struct StageImportFileConfig {
    bucket: String,
    key: Option<String>,
    prefix: String,
    local_path: String,
}

#[derive(Debug)]
pub struct CleanupImportFileConfig {
    bucket: String,
    source_key: SourceKey,
    target_key: StagedKey,
    delete_key: DeleteKey,
    local_path: LocalPathBuf,
    pub metadata: S3Metadata,
}

impl S3ObjectKey {

    fn from_components(prefix: Option<&str>, bucket: Option<&str>, key: &str) -> Result<Self> {

        let key = PathBuf::from("")
            .join(bucket.map(PathBuf::from)
                .unwrap_or(PathBuf::from(""))
            ).join(prefix.map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(""))
            ).join(key)
            .into_string()
            .map_err(|err| anyhow!("Invalid string in path: {:?}", err))?;
       Ok(
            S3ObjectKey(key)
        )
    }
}

impl From<&S3ObjectKey> for String {

    fn from(key: &S3ObjectKey) -> String {
        key.0.clone()
    }
}

impl GetImportFileConfig {
    pub fn new(bucket: &str, get_prefix: Option<&str>, stage_prefix: &str, local_path: &str) -> Self {
        Self {
            prefix: get_prefix.map(|s| s.into()),
            config: StageImportFileConfig {
                bucket: bucket.into(),
                key: None,
                prefix: stage_prefix.into(),
                local_path: local_path.into(),
            }
        }
    }

    pub async fn get_import_file(self, s3_client: &Client) -> Result<StageImportFileConfig> {

        let prefix = self.prefix.as_ref().map(|s| s.as_str()).unwrap_or("");
        let s3_objects = s3_client.list_objects_v2()
            .bucket(&self.config.bucket)
            .prefix(prefix)
            .send()
            .await?;

        extract_import_file_key(self, s3_objects)

    }

}

impl StageImportFileConfig {
    pub async fn stage_import_file(self, s3_client: &Client) -> Result<CleanupImportFileConfig> {
        let key = self.key.as_ref().ok_or(anyhow!("No key found"))?;

        let mut s3_object = s3_client.get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await?;
        let (local_path, target_key, source_key, delete_key): (LocalPathBuf, StagedKey, SourceKey, DeleteKey) = create_target_paths(&self, key)?;
        let mut file = File::create(&local_path).await?;
        while let Some(bytes) = s3_object.body.try_next().await? {
            file.write_all(&bytes).await?;
        }

        Ok(
            CleanupImportFileConfig {
                bucket: self.bucket,
                source_key,
                target_key,
                delete_key,
                local_path,
                metadata: s3_object.metadata,
            }
        )
    }
}

impl CleanupImportFileConfig {

    pub async fn clean_up(&self, s3_client: &Client) -> Result<()> {
        let source_str = String::from(&self.source_key);
        let encoded_source = encode(source_str.as_str());
        // TO DO: This will error if the object > 5 GB
        let _ = s3_client.copy_object()
            .bucket(&self.bucket)
            .key(&self.target_key)
            .copy_source(encoded_source)
            .send()
            .await?;
        let _ = s3_client.delete_object()
            .bucket(&self.bucket)
            .key(&self.delete_key)
            .send()
            .await?;
        Ok(())
    }

    pub fn local_path_str(&self) -> Result<String> {
        self.local_path
            .clone()
            .into_string()
            .map_err(|err| anyhow!("Could not convert path to string: {:?}", err))
    }
}

fn extract_import_file_key(config: GetImportFileConfig, s3_objects: ListObjectsV2Output) -> Result<StageImportFileConfig> {
    // ListObjectsV2Output.contents => Option<Vec<Object>>
    // Object.key => Option<String>
    // Take the last object returned, if it exists, and return the
    //  object's key if it ends with the .zip extension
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
        Err(anyhow!("Expected contents of {} at {} to contain only .zip files. No files found or non-zip file found.", config.config.bucket, config.prefix.unwrap_or("".to_string())))
    }
}


fn create_target_paths(config: &StageImportFileConfig, key: &str) -> Result<(LocalPathBuf, StagedKey, SourceKey, DeleteKey)> {
    let mut local_path_buf: LocalPathBuf = PathBuf::from(&config.local_path);
    let key_buf = PathBuf::from(key);
    let key_file_name = key_buf.file_name()
        .ok_or(
            anyhow!("Invalid file name")
    )?;
    local_path_buf = local_path_buf.join(key_file_name);

    // key for saving the imported object in S3; requires a new prefix appended to the original filename
    let new_key: StagedKey = S3ObjectKey::from_components(
        Some(config.prefix.as_str()),
        None, key_file_name
            .to_str()
            .ok_or(anyhow!("Invalid key string"))? // conversion from &OsStr to &str; fails if non-Unicode
    )?;
    // key for copying the imported object; requires bucket appended to the original key (which should include any prefix)
    let source: SourceKey = S3ObjectKey::from_components(None, Some(config.bucket.as_str()), key)?;
    // key for deleting the original object; bucket is separate API parameter
    let delete: DeleteKey = S3ObjectKey::from_components(None, None, key)?;
    Ok((local_path_buf, new_key, source, delete))
}



#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_s3::types::Object;
    use aws_sdk_s3::primitives::ByteStream;
    use aws_sdk_s3::operation::{get_object::GetObjectOutput};
    use tokio::io::AsyncReadExt;

    use aws_smithy_mocks::{mock, mock_client, Rule};
    use tempfile::tempdir;

    fn list_objects_output() -> ListObjectsV2Output {
        let keys = [
            "/some/aws/key/file_01.zip",
            "/some/aws/key/file_02.zip",
            "/some/aws/key/file_03.zip",
        ];
        let mut builder = ListObjectsV2Output::builder();
        for key in keys {
            let object = Object::builder()
                .key(key)
                .build();
            builder = builder.contents(object);
        }
        builder.build()
    }

    fn get_object_output() -> GetObjectOutput {
        GetObjectOutput::builder()
            .body(ByteStream::from_static(b"Some bytes"))
            .metadata("user_email".to_string(),
                    "admin@example.com".to_string())
            .build()
    }

    fn list_objects_rule() -> Rule {
        let list_obj_rule = mock!(Client::list_objects_v2)
            .match_requests(|req| req.bucket() == Some("some_bucket")
                && req.prefix() == Some("some/aws/prefix")
            )
            .then_output( || list_objects_output());
        list_obj_rule
    }

    fn get_object_rule() -> Rule {
        let get_obj_rule = mock!(Client::get_object)
            .match_requests(|req| req.bucket() == Some("some_bucket")
                && req.key() == Some("some/aws/key/file_03.zip")
            )
            .then_output(|| get_object_output());
        get_obj_rule
    }

    #[tokio::test]
    async fn gets_key_of_last_file() {
        let client = mock_client!(aws_sdk_s3, [&list_objects_rule()]);
        let config = GetImportFileConfig {
            prefix: Some("some/aws/prefix".into()),
            config: StageImportFileConfig {
                bucket: "some_bucket".into() ,
                key: None,
                prefix: "some/other/aws/prefix".into(),
                local_path: "/data".into()
            }
        };
        let results = config.get_import_file(&client).await;
        assert_eq!(results.unwrap().key, Some("/some/aws/key/file_03.zip".to_string()));
    }

    #[tokio::test]
    async fn fetches_and_persists_file() {
        let client = mock_client!(aws_sdk_s3, [&get_object_rule()]);

        let dir = tempdir().unwrap();

        let staged_config = StageImportFileConfig {
            bucket: "some_bucket".into(),
            key: Some("some/aws/key/file_03.zip".into()),
            prefix: "some/other/aws/prefix".into(),
            local_path: dir.path().to_owned().into_string().unwrap(),
        };
        let result = staged_config.stage_import_file(&client).await.unwrap();
        let mut local_file = File::open(result.local_path).await.unwrap();
        let mut contents = String::new();
        local_file.read_to_string(&mut contents).await.unwrap();
        assert_eq!("Some bytes", contents);

    }



    #[test]
    fn creates_keys_for_staging() {
        let staged_import_config = StageImportFileConfig {
            bucket: "some_bucket".to_owned(),
            key: Some("some/aws/key/file.zip".to_owned()),
            prefix: "some/other/aws/prefix".to_owned(),
            local_path: "/some/path/local".to_owned(),
        };
        let paths = create_target_paths(&staged_import_config,
            "some/aws/key/file.zip").unwrap();

        assert_eq!(paths.0, PathBuf::from("/some/path/local/file.zip"));
        assert_eq!(String::from(&paths.1), "some/other/aws/prefix/file.zip".to_owned());
        assert_eq!(String::from(&paths.2), "some_bucket/some/aws/key/file.zip".to_owned());
        assert_eq!(String::from(&paths.3), "some/aws/key/file.zip".to_owned());
    }
}
