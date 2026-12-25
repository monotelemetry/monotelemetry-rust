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

use monotelemetry::EmitterBuilder;
use monotelemetry_opentelemetry::OpenTelemetrySink;
use monotelemetry_opentelemetry::opentelemetry::InstrumentationScope;
use monotelemetry_opentelemetry::opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_otlp::LogExporter;
use opentelemetry_otlp::WithExportConfig as _;

pub fn collector(app: &EmitterBuilder, endpoint: &str) -> (OpenTelemetrySink, SdkLoggerProvider) {
    let resource = monotelemetry_opentelemetry::resource(app.source_fields());
    let exporter = LogExporter::builder()
        .with_http()
        .with_endpoint(endpoint)
        .build()
        .unwrap();
    let provider = SdkLoggerProvider::builder()
        .with_resource(resource.clone())
        .with_batch_exporter(exporter)
        .build();
    let sink = OpenTelemetrySink::new(
        InstrumentationScope::builder("monotelemetry").build(),
        provider.clone(),
    )
    .with_resource(resource);
    (sink, provider)
}
