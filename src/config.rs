use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
pub struct Args {
    /// Bind address for api
    #[clap(long, default_value = "0.0.0.0:8080")]
    pub(crate) bind_addr: String,

    /// S3 / Minio bucket
    #[clap(env)]
    pub s3_bucket: String,

    /// S3 / Minio access key
    #[clap(env)]
    pub s3_access_key: String,

    /// S3 / Minio secret key
    #[clap(env)]
    pub s3_secret_key: String,

    /// S3 / Minio url
    #[clap(env)]
    pub s3_url: String,

    /// S3 region, can be anything if using minio
    #[clap(env, default_value = "us-west-2")]
    pub s3_region: String,

    #[clap(short, long)]
    pub cluster_cfg: PathBuf,

    #[clap(short, long, default_value = "./manager.db")]
    pub db_path: PathBuf,
}
