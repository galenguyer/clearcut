use aws_sdk_s3::Client;

/// Create an S3 client for a custom endpoint.
///
/// `s3_url` is the endpoint (e.g. a MinIO URL) and `s3_region` the region
/// name used for SigV4 signing. Callers validate that both environment
/// variables are set before calling.
///
/// `force_path_style(true)` preserves the path-style addressing the previous
/// rusoto client used with custom endpoints.
pub async fn create_client(s3_region: String, s3_url: String) -> Client {
    let sdk_config = aws_config::from_env()
        .region(aws_config::Region::new(s3_region))
        .endpoint_url(&s3_url)
        .load()
        .await;
    let s3_config = aws_sdk_s3::config::Builder::from(&sdk_config)
        .force_path_style(true)
        .build();
    Client::from_conf(s3_config)
}
