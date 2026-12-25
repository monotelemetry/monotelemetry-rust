// Copyright 2026 MonoTelemetry Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::time::Duration;

use monotelemetry::Scope;
use opentelemetry::InstrumentationScope;
use opentelemetry_http::Bytes;
use opentelemetry_http::HttpClient;
use opentelemetry_http::HttpError;
use opentelemetry_http::Request;
use opentelemetry_http::Response;
use opentelemetry_otlp::ExporterBuildError;
use opentelemetry_otlp::LogExporter;
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_otlp::WithHttpConfig as _;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use serde_json::Map;
use serde_json::Value;

use crate::OtelSink;
use crate::resource;

#[derive(Debug)]
struct Transport(ureq::Agent);

#[async_trait::async_trait]
impl HttpClient for Transport {
    async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        Scope::suppress(|| {
            let (parts, payload) = request.into_parts();
            let response = self.0.run(Request::from_parts(parts, payload.as_ref()))?;
            let (parts, mut body) = response.into_parts();
            let data = body.with_config().limit(64 * 1024).read_to_vec()?;
            Ok(Response::from_parts(parts, data.into()))
        })
    }
}

impl OtelSink {
    pub fn http(source: &Map<String, Value>, endpoint: &str) -> Result<Self, ExporterBuildError> {
        const TIMEOUT: Duration = Duration::from_secs(5);
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .timeout_global(Some(TIMEOUT))
            .build()
            .into();
        let (base, query) = endpoint.split_at(endpoint.find('?').unwrap_or(endpoint.len()));
        let base = base.trim_end_matches('/');
        let base = base.strip_suffix("/v1/logs").unwrap_or(base);
        let exporter = LogExporter::builder()
            .with_http()
            .with_http_client(Transport(agent))
            .with_endpoint(format!("{base}/v1/logs{query}"))
            .build()?;
        let resource = resource(source);
        let provider = SdkLoggerProvider::builder()
            .with_resource(resource.clone())
            .with_batch_exporter(exporter)
            .build();
        Ok(Self::new(
            InstrumentationScope::builder("monotelemetry").build(),
            provider,
        )
        .with_resource(resource))
    }
}
