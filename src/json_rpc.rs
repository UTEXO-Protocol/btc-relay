// Copyright (C) 2026 Utexo.
// See LICENSE for copying information.

//! JSON-RPC over HTTP with the request format, reply rules and error text of alloy 2.0.1,
//! except that a call without params omits the field: JSON-RPC 2.0 allows no `null` params.

use anyhow::anyhow;
use serde::de::{self, DeserializeOwned, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use serde_json::Value;
use std::fmt;

#[derive(Serialize)]
struct Request<'a> {
    method: &'a str,
    #[serde(skip_serializing_if = "no_params")]
    params: &'a Value,
    id: u64,
    jsonrpc: &'static str,
}

/// JSON-RPC 2.0: params are an array or an object, or absent.
fn no_params(params: &&Value) -> bool {
    params.is_null()
}

struct ErrorPayload {
    code: i64,
    message: String,
    data: Option<Box<RawValue>>,
}

impl fmt::Display for ErrorPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "error code {}: {}", self.code, self.message)?;
        if let Some(data) = &self.data {
            write!(f, ", data: {data}")?;
        }
        Ok(())
    }
}

impl<'de> Deserialize<'de> for ErrorPayload {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PayloadVisitor;
        impl<'de> Visitor<'de> for PayloadVisitor {
            type Value = ErrorPayload;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON-RPC 2.0 error object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<ErrorPayload, A::Error> {
                let (mut code, mut message, mut data) = (None, None, None);
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "code" if code.is_some() => return Err(de::Error::duplicate_field("code")),
                        "code" => code = Some(map.next_value()?),
                        "message" if message.is_some() => {
                            return Err(de::Error::duplicate_field("message"))
                        }
                        "message" => message = Some(map.next_value()?),
                        "data" if data.is_some() => return Err(de::Error::duplicate_field("data")),
                        "data" => data = Some(map.next_value()?),
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(ErrorPayload {
                    code: code.ok_or_else(|| de::Error::missing_field("code"))?,
                    message: message.unwrap_or_default(),
                    data,
                })
            }
        }
        deserializer.deserialize_any(PayloadVisitor)
    }
}

/// A response id. Its value is checked and dropped.
struct Id;

impl<'de> Deserialize<'de> for Id {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IdVisitor;
        impl Visitor<'_> for IdVisitor {
            type Value = Id;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string, a number, or null")
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Id, E> {
                Ok(Id)
            }
            fn visit_str<E: de::Error>(self, _: &str) -> Result<Id, E> {
                Ok(Id)
            }
            fn visit_unit<E: de::Error>(self) -> Result<Id, E> {
                Ok(Id)
            }
        }
        deserializer.deserialize_any(IdVisitor)
    }
}

enum Response {
    Success(Box<RawValue>),
    Failure(ErrorPayload),
}

impl<'de> Deserialize<'de> for Response {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ResponseVisitor;
        impl<'de> Visitor<'de> for ResponseVisitor {
            type Value = Response;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON-RPC response object, consisting of either a result or an error")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Response, A::Error> {
                let (mut result, mut error, mut id) = (None, None, None);
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "result" if result.is_some() => {
                            return Err(de::Error::duplicate_field("result"))
                        }
                        "result" => result = Some(map.next_value()?),
                        "error" if error.is_some() => {
                            return Err(de::Error::duplicate_field("error"))
                        }
                        "error" => error = Some(map.next_value()?),
                        "id" if id.is_some() => return Err(de::Error::duplicate_field("id")),
                        "id" => id = Some(map.next_value::<Id>()?),
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                match (result, error) {
                    (Some(result), None) => Ok(Response::Success(result)),
                    (None, Some(error)) => Ok(Response::Failure(error)),
                    (None, None) => Err(de::Error::missing_field("result or error")),
                    (Some(_), Some(_)) => {
                        Err(de::Error::custom("result and error are mutually exclusive"))
                    }
                }
            }
        }
        deserializer.deserialize_map(ResponseVisitor)
    }
}

enum Packet {
    Single(Response),
    Batch,
}

impl<'de> Deserialize<'de> for Packet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PacketVisitor;
        impl<'de> Visitor<'de> for PacketVisitor {
            type Value = Packet;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a single response or a batch of responses")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Packet, A::Error> {
                while seq.next_element::<Response>()?.is_some() {}
                Ok(Packet::Batch)
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Packet, A::Error> {
                Response::deserialize(de::value::MapAccessDeserializer::new(map))
                    .map(Packet::Single)
            }
        }
        deserializer.deserialize_any(PacketVisitor)
    }
}

/// alloy prints each of these errors twice: once as the error, once as its source.
fn twice(text: String) -> anyhow::Error {
    anyhow!(text.clone()).context(text)
}

fn transport(err: reqwest::Error) -> anyhow::Error {
    let text = err.to_string();
    anyhow::Error::new(err).context(text)
}

/// A reply that is a bare error object is an error response.
fn deser_err(err: serde_json::Error, text: &str) -> anyhow::Error {
    match serde_json::from_str::<ErrorPayload>(text) {
        Ok(payload) => error_response(payload),
        Err(_) => {
            let msg = format!("deserialization error: {err}\n{text}");
            anyhow::Error::new(err).context(msg)
        }
    }
}

fn error_response(payload: ErrorPayload) -> anyhow::Error {
    anyhow!("server returned an error response: {payload}")
}

pub(crate) struct RpcNode {
    client: reqwest::blocking::Client,
    url: reqwest::Url,
    next_id: u64,
}

impl RpcNode {
    pub(crate) fn new(url: reqwest::Url) -> Self {
        Self {
            client: reqwest::blocking::Client::builder()
                .timeout(None)
                .build()
                .expect("Client::new()"),
            url,
            next_id: 0,
        }
    }

    pub(crate) fn request<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: Value,
    ) -> anyhow::Result<T> {
        let id = self.next_id;
        self.next_id += 1;
        let response = self
            .client
            .post(self.url.clone())
            .json(&Request {
                method,
                params: &params,
                id,
                jsonrpc: "2.0",
            })
            .send()
            .map_err(transport)?;
        let status = response.status();
        let body = response.bytes().map_err(transport)?;
        if !status.is_success() {
            let text = String::from_utf8_lossy(&body);
            return Err(twice(if text.is_empty() {
                format!(
                    "HTTP error {status} with empty body",
                    status = status.as_u16()
                )
            } else {
                format!("HTTP error {} with body: {text}", status.as_u16())
            }));
        }
        match serde_json::from_slice::<Packet>(&body) {
            Err(e) => Err(deser_err(e, &String::from_utf8_lossy(&body))),
            Ok(Packet::Batch) => Err(twice("received batch response from single request".into())),
            Ok(Packet::Single(Response::Failure(payload))) => Err(error_response(payload)),
            Ok(Packet::Single(Response::Success(raw))) => {
                serde_json::from_str(raw.get()).map_err(|e| deser_err(e, raw.get()))
            }
        }
    }
}
