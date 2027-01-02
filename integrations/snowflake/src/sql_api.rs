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

use std::io;
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use monotelemetry_batch::write_error;
use serde_json::Value;
use ureq::Agent;
use ureq::AsSendBody;
use ureq::RequestExt as _;
use ureq::http::HeaderValue;
use ureq::http::Request;
use ureq::http::StatusCode;
use ureq::http::Uri;
use ureq::http::request::Builder;

#[derive(Clone)]
pub struct Authorization(Arc<Mutex<HeaderValue>>);

impl Authorization {
    fn header(token: &str) -> io::Result<HeaderValue> {
        let invalid_token = || io::Error::new(ErrorKind::InvalidInput, "invalid Snowflake token");
        if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(invalid_token());
        }
        let mut authorization =
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| invalid_token())?;
        authorization.set_sensitive(true);
        Ok(authorization)
    }

    pub fn replace(&self, token: &str) -> io::Result<()> {
        let value = Self::header(token)?;
        *self.0.lock().unwrap() = value;
        Ok(())
    }
}

pub struct SqlApi {
    agent: Agent,
    url: String,
    pub authorization: Authorization,
}

impl SqlApi {
    pub fn new(endpoint: &str, token: &str) -> io::Result<Self> {
        let invalid_endpoint =
            || io::Error::new(ErrorKind::InvalidInput, "invalid Snowflake endpoint");
        let uri: Uri = endpoint.parse().map_err(|_| invalid_endpoint())?;
        let authority = uri.authority().ok_or_else(invalid_endpoint)?;
        let host = authority.host();
        let local = uri.scheme_str() == Some("http") && matches!(host, "127.0.0.1" | "[::1]");
        if (uri.scheme_str() != Some("https") && !local)
            || host.is_empty()
            || (authority.as_str() != host && authority.port().is_none())
            || uri.path() != "/"
            || uri.query().is_some()
            || endpoint.contains(['@', '#'])
        {
            return Err(invalid_endpoint());
        }
        let authorization = Authorization(Arc::new(Mutex::new(Authorization::header(token)?)));
        const USER_AGENT: &str = concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION"));
        let agent = Agent::config_builder()
            .user_agent(USER_AGENT)
            .accept("application/json")
            .max_redirects(0)
            .http_status_as_error(false)
            .proxy(None)
            .build()
            .new_agent();
        let url = format!("{}/api/v2/statements", endpoint.trim_end_matches('/'));
        Ok(Self {
            agent,
            url,
            authorization,
        })
    }

    pub fn execute(&self, mut statement: Value) -> io::Result<Value> {
        const TIMEOUT: Duration = Duration::from_secs(60);
        const POLL: Duration = Duration::from_millis(250);
        statement["timeout"] = TIMEOUT.as_secs().into();
        let deadline = Instant::now() + TIMEOUT + Duration::from_secs(5);
        let body = serde_json::to_vec(&statement)?;
        drop(statement);
        let (mut status, mut result) = self.send(Request::post(&self.url), body, deadline)?;
        if status == StatusCode::ACCEPTED {
            let handle = result["statementHandle"]
                .as_str()
                .filter(|id| {
                    id.split('-').map(str::len).eq([8, 4, 4, 4, 12])
                        && id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
                })
                .ok_or_else(|| {
                    io::Error::new(ErrorKind::InvalidData, "invalid Snowflake statement handle")
                })?
                .to_owned();
            let url = format!("{}/{handle}", self.url);
            loop {
                thread::sleep(POLL);
                (status, result) = self.send(Request::get(&url), (), deadline)?;
                let pending = status == StatusCode::ACCEPTED
                    || (status == StatusCode::TOO_MANY_REQUESTS && result["code"] == "333334");
                match result["statementHandle"].as_str() {
                    Some(id) if id == handle => {}
                    None if !pending => {}
                    _ => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "unexpected Snowflake statement handle",
                        ));
                    }
                }
                if !pending {
                    break;
                }
            }
        }
        if status == StatusCode::OK && result["code"] == "090001" && result["sqlState"] == "00000" {
            return Ok(result);
        }
        let code = result["code"]
            .as_str()
            .filter(|code| code.len() == 6 && code.bytes().all(|b| b.is_ascii_digit()));
        let message = match code {
            Some(code) => format!("Snowflake statement failed (HTTP {status}, code {code})"),
            None => format!("Snowflake statement failed (HTTP {status})"),
        };
        Err(write_error(message))
    }

    fn send(
        &self,
        request: Builder,
        body: impl AsSendBody,
        deadline: Instant,
    ) -> io::Result<(StatusCode, Value)> {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| io::Error::new(ErrorKind::TimedOut, "Snowflake statement timed out"))?;
        let authorization = self.authorization.0.lock().unwrap().clone();
        let mut response = request
            .header("Authorization", authorization)
            .header("Content-Type", "application/json")
            .body(body)
            .map_err(io::Error::other)?
            .with_agent(&self.agent)
            .configure()
            .timeout_global(Some(remaining))
            .run()
            .map_err(transport_error)?;
        let status = response.status();
        let bytes = response
            .body_mut()
            .with_config()
            .limit(64 * 1024)
            .read_to_vec()
            .map_err(transport_error)?;
        let result = match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            Err(_) if status.is_success() => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid Snowflake response",
                ));
            }
            Err(_) => Value::Null,
        };
        Ok((status, result))
    }
}

fn transport_error(error: ureq::Error) -> io::Error {
    let kind = match error {
        ureq::Error::Timeout(_) => ErrorKind::TimedOut,
        ureq::Error::Io(error) => error.kind(),
        _ => ErrorKind::Other,
    };
    io::Error::new(kind, "Snowflake SQL API request failed")
}
