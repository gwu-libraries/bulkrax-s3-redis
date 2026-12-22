use crate::bulkrax_redis::config::{JobQueueCommand, RedisConfig};
use redis::Client;
use anyhow::Result;

pub fn initialize_job(redis_config: &RedisConfig, job: JobQueueCommand) -> Result<()> {
    let client = Client::open(redis_config.to_url())?;
    let mut conn = client.get_connection()?;
    let json_arg = job.to_json()?;
    let queue_name = format!("queue:{}", job.queue());
    let _ = redis::cmd("LPUSH").arg(queue_name).arg(json_arg).exec(&mut conn)?;
    Ok(())
}
