use std::time::Duration;

use opentelemetry_proto::{
    tonic::collector::logs::v1::{
        ExportLogsServiceRequest, logs_service_client::LogsServiceClient,
    },
    transform::{
        common::tonic::ResourceAttributesWithSchema, logs::tonic::group_logs_by_resource_and_scope,
    },
};

pub mod error;
use error::Error;
pub use opentelemetry_proto;

pub mod retry;
use opentelemetry_sdk::{
    Resource,
    error::{OTelSdkError, OTelSdkResult},
    logs::{LogBatch, LogExporter},
};
use retry::RetryPolicy;
use tokio::sync::Mutex;
use tonic::{codec::CompressionEncoding, transport::Channel};

use crate::retry::export_with_retry;

pub trait Runtime: Clone + Send + Sync + 'static {
    /// Spawn a new task or thread, which executes the given future.
    ///
    /// # Note
    ///
    /// This is mainly used to run batch span processing in the background. Note, that the function
    /// does not return a handle. OpenTelemetry will use a different way to wait for the future to
    /// finish when the caller shuts down.
    ///
    /// At the moment, the shutdown happens by blocking the
    /// current thread. This means runtime implementations need to make sure they can still execute
    /// the given future even if the main thread is blocked.
    fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static;

    /// Return a future that resolves after the specified [Duration].
    fn delay(&self, duration: Duration) -> impl Future<Output = ()> + Send + 'static;
}

/// OtlpLogsExporter is a log exporter for OpenTelemetry that uses Tonic to send
/// logs to a collector.
///
/// It allows you to specify a retry policy for retrying failed requests based
/// on whether the Otel errors are retryable or not.
pub struct OtlpLogsExporter<R> {
    runtime: R,
    client: Mutex<LogsServiceClient<Channel>>,
    retry_policy: RetryPolicy,
    resource: ResourceAttributesWithSchema,
}

impl<R> std::fmt::Debug for OtlpLogsExporter<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpLogsExporter").finish()
    }
}

impl<R> OtlpLogsExporter<R>
where
    R: Runtime,
{
    pub async fn with_default_retry(runtime: R, endpoint: &str) -> Result<Self, Error> {
        let retry_policy = RetryPolicy {
            max_retries: 3,
            initial_delay_ms: 100,
            max_delay_ms: 1600,
            jitter_ms: 100,
        };

        Self::new(runtime, endpoint, retry_policy).await
    }

    pub fn with_channel(runtime: R, channel: Channel, retry_policy: RetryPolicy) -> Self {
        let client = LogsServiceClient::new(channel)
            .send_compressed(CompressionEncoding::Zstd)
            .accept_compressed(CompressionEncoding::Zstd);

        Self {
            runtime,
            retry_policy,
            client: Mutex::new(client),
            resource: Default::default(),
        }
    }

    pub async fn new(runtime: R, endpoint: &str, retry_policy: RetryPolicy) -> Result<Self, Error> {
        let channel_builder = Channel::from_shared(endpoint.to_string())?;
        let channel = channel_builder.connect().await?;
        Ok(Self::with_channel(runtime, channel, retry_policy))
    }

    /// Export a single logs request.
    ///
    /// This function will retry if the request fails based on the exporter's
    /// retry policy.
    pub async fn send_request(&mut self, request: ExportLogsServiceRequest) -> Result<(), Error> {
        let mut client = self.client.lock().await;
        export_with_retry(
            self.runtime.clone(),
            &mut client,
            &self.retry_policy,
            &request,
        )
        .await
    }
}

impl<R> LogExporter for OtlpLogsExporter<R>
where
    R: Runtime,
{
    async fn export(&self, batch: LogBatch<'_>) -> OTelSdkResult {
        let resource_logs = group_logs_by_resource_and_scope(batch, &self.resource);
        let request = ExportLogsServiceRequest { resource_logs };

        let mut client = self.client.lock().await;

        match export_with_retry(
            self.runtime.clone(),
            &mut client,
            &self.retry_policy,
            &request,
        )
        .await
        {
            Ok(_) => Ok(()),
            Err(error) => Err(OTelSdkError::InternalFailure(format!(
                "OTLP export error: {error:?}"
            ))),
        }
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.resource = resource.into();
    }
}

#[cfg(test)]
mod tests {
    use crate::retry::{RetryErrorType, classify_tonic_status};
    use tonic::Status;

    #[test]
    fn test_classify_unavailable_error() {
        let status = Status::unavailable("Service unavailable");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::Retryable);
    }

    #[test]
    fn test_classify_invalid_argument_error() {
        let status = Status::invalid_argument("Bad request");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_deadline_exceeded_error() {
        let status = Status::deadline_exceeded("Timeout");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::Retryable);
    }

    #[test]
    fn test_classify_cancelled_error() {
        let status = Status::cancelled("Request cancelled");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::Retryable);
    }

    #[test]
    fn test_classify_permission_denied_error() {
        let status = Status::permission_denied("Not authorized");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_unauthenticated_error() {
        let status = Status::unauthenticated("Authentication failed");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_internal_error() {
        let status = Status::internal("Internal server error");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_resource_exhausted_without_retry_info() {
        let status = Status::resource_exhausted("Too many requests");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_not_found_error() {
        let status = Status::not_found("Resource not found");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_already_exists_error() {
        let status = Status::already_exists("Resource already exists");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_failed_precondition_error() {
        let status = Status::failed_precondition("Precondition failed");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_out_of_range_error() {
        let status = Status::out_of_range("Value out of range");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::Retryable);
    }

    #[test]
    fn test_classify_unimplemented_error() {
        let status = Status::unimplemented("Feature not implemented");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }

    #[test]
    fn test_classify_data_loss_error() {
        let status = Status::data_loss("Data loss occurred");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::Retryable);
    }

    #[test]
    fn test_classify_unknown_error() {
        let status = Status::unknown("Unknown error");
        let classification = classify_tonic_status(&status);
        assert_eq!(classification, RetryErrorType::NonRetryable);
    }
}
