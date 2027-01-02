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

use std::env;

use jiff::Timestamp;
use monotelemetry::Context;
use monotelemetry::Emitter;
use monotelemetry::Scope;
use monotelemetry_snowflake::SnowflakeConfig;
use monotelemetry_snowflake::SnowflakeSink;

#[tokio::test]
#[ignore]
async fn writes_to_an_existing_table() -> Result<(), Box<dyn std::error::Error>> {
    let sink = SnowflakeSink::new(SnowflakeConfig {
        endpoint: &env::var("SNOWFLAKE_ENDPOINT")?,
        token: &env::var("SNOWFLAKE_TOKEN").map_err(|_| "missing Snowflake token")?,
        warehouse: &env::var("SNOWFLAKE_WAREHOUSE")?,
        database: &env::var("SNOWFLAKE_DATABASE")?,
        schema: &env::var("SNOWFLAKE_SCHEMA")?,
        table: &env::var("SNOWFLAKE_TABLE")?,
    })?;
    let emitter = Emitter::builder()
        .source("service", "comments")
        .source("service_version", "1.2.3")
        .sink(sink.clone())
        .build();
    {
        let _emitter = Scope::bind(emitter);
        let _scope = Scope::bind(
            Context::current()
                .with("run_id", Timestamp::now().as_nanosecond())
                .with("user_id", "U7"),
        );
        monotelemetry::event!(
            "comment.posted",
            mentions = 2,
            tags = ["a", "中文"],
            stats = serde_json::json!({"score": 0.125, "ids": [7, u64::MAX], "enabled": true}),
            missing = None::<u32>
        );
        monotelemetry::event!("notification.sent", recipient_id = "U8");
    }
    sink.shutdown().await;
    Ok(())
}
