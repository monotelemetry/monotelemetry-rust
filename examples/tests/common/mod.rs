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

use monotelemetry::emitter::EmitterBuilder;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use monotelemetry_opentelemetry::opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_otlp::LogExporter;
use opentelemetry_otlp::WithExportConfig as _;

pub fn collector(app: &EmitterBuilder, endpoint: &str) -> (OpenTelemetrySink, SdkLoggerProvider) {
    let exporter = LogExporter::builder()
        .with_http()
        .with_endpoint(endpoint)
        .build()
        .unwrap();
    OpenTelemetrySink::from_source(
        app.as_ref(),
        SdkLoggerProvider::builder().with_batch_exporter(exporter),
    )
}
