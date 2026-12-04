//! The far end: enough of the JSON API to answer one Location, and what a
//! test or the System Tests put on loopback.
//!
//! Not Cloud Storage. One session holds objects in memory, checks every
//! request for one bearer token, and answers the four calls with the
//! shapes the API answers them — the object list, the media, the object
//! resource, the error with its reason. It honors `ifGenerationMatch` on
//! each as the service does (*request preconditions*): a get or a delete
//! of an object that is not there is `404 notFound`, and a condition that
//! does not hold is `412 conditionNotMet`, `0` holding only where nothing
//! is. A Location that needs durability or a token it obtains itself
//! talks to the service through [`crate::Client`].

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::time::Duration;

use serde_json::{Value, json};
use transport::Taken;
use transport::error::Result;

use crate::origin;
use codec::percent::decode;
use http::server;
use net::http::{Request, Response};

/// What the client did, as [`Session::serve_one`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The client listed `prefix` in `bucket`.
    Listed { bucket: String, prefix: String },
    /// The client fetched this object.
    Retrieved(String),
    /// The client uploaded an object; here is the Stream.
    Stored(Taken),
    /// The client deleted this object.
    Deleted(String),
    /// The client was answered with this error reason.
    Refused(String),
}

/// The `Authorization` a far end expects of `token`: what a loopback's near
/// end, built with the token rather than handed an identity, presents
/// beside it, so the pair agree in one place.
#[must_use]
pub fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

pub struct Session {
    token: String,
    objects: BTreeMap<String, Vec<u8>>,
    /// Each object's generation: the count of writes this session had made
    /// when it was written, so one written again has a new one.
    generations: BTreeMap<String, u64>,
    writes: u64,
    timeout: Option<Duration>,
}

impl Session {
    /// Answer requests presenting `token`.
    #[must_use]
    pub fn new(token: &str) -> Self {
        Self {
            token: token.to_string(),
            objects: BTreeMap::new(),
            generations: BTreeMap::new(),
            writes: 0,
            timeout: None,
        }
    }

    /// Give up on a client that stops mid-request after `timeout`.
    #[must_use]
    pub const fn timing_out_after(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Hold these objects, keyed `bucket/name`.
    #[must_use]
    pub fn with_objects(mut self, objects: BTreeMap<String, Vec<u8>>) -> Self {
        for (held, bytes) in objects {
            self.write(held, bytes);
        }
        self
    }

    /// What is held now, keyed `bucket/name`, uploads and deletes included.
    #[must_use]
    pub fn objects(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.objects
    }

    /// Accept one connection on `listener`, answer its one request, and say
    /// what it was.
    ///
    /// # Errors
    /// Where the connection could not be accepted, broke, or sent nothing.
    pub fn serve_one(&mut self, listener: &TcpListener) -> Result<Event> {
        // A far end holds no Clock: its one request counts on the
        // operating system's.
        let clock = std::sync::Arc::new(xcore::SystemClock);
        server::serve_one(listener, self.timeout, clock, |request| {
            self.answer(request)
        })
    }

    fn answer(&mut self, request: &Request) -> (Event, Response) {
        let bearer = bearer(&self.token);
        let presented = request.header_value("authorization").unwrap_or_default();
        if !codec::constant_time::equal(presented.as_bytes(), bearer.as_bytes()) {
            return refused(401, "authError", "Invalid Credentials");
        }
        let (upload, rest) = match request.path.strip_prefix("/upload") {
            Some(rest) => (true, rest),
            None => (false, request.path.as_str()),
        };
        let Some(rest) = rest.strip_prefix("/storage/v1/b/") else {
            return refused(404, "notFound", "Not Found");
        };
        let (bucket, name) = match rest.split_once("/o") {
            Some((bucket, "")) => (decode(bucket), None),
            Some((bucket, name)) => (decode(bucket), name.strip_prefix('/').map(decode)),
            None => return refused(404, "notFound", "Not Found"),
        };
        match (request.method.as_str(), upload, name) {
            ("GET", false, None) => self.list(&bucket, request),
            ("GET", false, Some(name)) => self.get(&bucket, &name, request),
            ("POST", true, None) => self.put(&bucket, request),
            ("DELETE", false, Some(name)) => self.delete(&bucket, &name, request),
            _ => refused(405, "methodNotAllowed", "not one of the four calls"),
        }
    }

    /// Whether `request`'s `ifGenerationMatch`, where it carries one, names
    /// the generation `held` lies in now: `0` where nothing does.
    fn holds(&self, request: &Request, held: &str) -> bool {
        let lying = self.generations.get(held).copied().unwrap_or_default();
        request
            .query_value("ifGenerationMatch")
            .is_none_or(|wanted| wanted == lying.to_string())
    }

    fn list(&self, bucket: &str, request: &Request) -> (Event, Response) {
        let prefix = request
            .query_value("prefix")
            .unwrap_or_default()
            .to_string();
        let under = format!("{bucket}/{prefix}");
        let items: Vec<Value> = self
            .objects
            .iter()
            .filter(|(held, _)| held.starts_with(&under))
            .map(|(held, bytes)| {
                let written = self.generations.get(held).copied().unwrap_or_default();
                resource(bucket, &held[bucket.len() + 1..], bytes.len(), written)
            })
            .collect();
        let mut listing = json!({ "kind": "storage#objects" });
        if !items.is_empty() {
            listing["items"] = Value::Array(items);
        }
        (
            Event::Listed {
                bucket: bucket.to_string(),
                prefix,
            },
            answer(200, &listing),
        )
    }

    fn get(&self, bucket: &str, name: &str, request: &Request) -> (Event, Response) {
        let held = format!("{bucket}/{name}");
        match self.objects.get(&held) {
            None => refused(404, "notFound", &format!("No such object: {held}")),
            Some(_) if !self.holds(request, &held) => not_met(),
            Some(bytes) => (
                Event::Retrieved(origin(bucket, name)),
                Response::new(200)
                    .header("Content-Type", "application/octet-stream")
                    .body(bytes),
            ),
        }
    }

    fn put(&mut self, bucket: &str, request: &Request) -> (Event, Response) {
        if request.query_value("uploadType") != Some("media") {
            return refused(400, "badRequest", "only uploadType=media is served");
        }
        let Some(name) = request.query_value("name") else {
            return refused(400, "required", "Required parameter: name");
        };
        if !self.holds(request, &format!("{bucket}/{name}")) {
            return not_met();
        }
        let written = self.write(format!("{bucket}/{name}"), request.body.clone());
        (
            Event::Stored(Taken::new(origin(bucket, name), request.body.clone())),
            answer(200, &resource(bucket, name, request.body.len(), written)),
        )
    }

    /// Hold `bytes` as `held` in a new generation, and say which.
    fn write(&mut self, held: String, bytes: Vec<u8>) -> u64 {
        self.writes += 1;
        self.generations.insert(held.clone(), self.writes);
        self.objects.insert(held, bytes);
        self.writes
    }

    fn delete(&mut self, bucket: &str, name: &str, request: &Request) -> (Event, Response) {
        let held = format!("{bucket}/{name}");
        if !self.objects.contains_key(&held) {
            return refused(404, "notFound", &format!("No such object: {held}"));
        }
        if !self.holds(request, &held) {
            return not_met();
        }
        self.generations.remove(&held);
        self.objects.remove(&held);
        (Event::Deleted(origin(bucket, name)), Response::new(204))
    }
}

/// An object resource of the `written`th write, as much of it as a listing
/// or an upload answer needs: its generation, and an `etag` as opaque as
/// the service's and unlike the generation, so a client that read one for
/// the other is caught.
fn resource(bucket: &str, name: &str, size: usize, written: u64) -> Value {
    json!({
        "kind": "storage#object",
        "name": name,
        "bucket": bucket,
        "size": size.to_string(),
        "generation": written.to_string(),
        "etag": format!("CK{written}EAE="),
    })
}

/// The service's answer to a condition that does not hold.
fn not_met() -> (Event, Response) {
    refused(
        412,
        "conditionNotMet",
        "At least one of the pre-conditions you specified did not hold.",
    )
}

fn answer(status: u16, body: &Value) -> Response {
    Response::new(status)
        .header("Content-Type", "application/json; charset=UTF-8")
        .body(body.to_string().as_bytes())
}

fn refused(status: u16, reason: &str, message: &str) -> (Event, Response) {
    let body = json!({
        "error": {
            "code": status,
            "message": message,
            "errors": [{ "message": message, "domain": "global", "reason": reason }],
        }
    });
    (Event::Refused(reason.to_string()), answer(status, &body))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bearing(request: Request) -> Request {
        request
            .header("Host", "storage.local")
            .header("Authorization", "Bearer ya29.token")
    }

    #[test]
    fn a_session_answers_in_the_json_apis_shapes_and_refuses_a_wrong_token() {
        let mut session = Session::new("ya29.token");
        let upload = Request::new("POST", "/upload/storage/v1/b/b/o")
            .query("uploadType", "media")
            .query("name", "in/k")
            .body(b"x");
        let (event, response) = session.answer(&bearing(upload));
        assert_eq!(response.status, 200);
        assert!(response.text().expect("text").contains(r#""name":"in/k""#));
        assert!(
            response
                .text()
                .expect("text")
                .contains(r#""generation":"1""#)
        );
        assert_eq!(
            event,
            Event::Stored(Taken::new("google-cloud-storage://b/in/k", b"x".to_vec()))
        );
        let again = Request::new("POST", "/upload/storage/v1/b/b/o")
            .query("uploadType", "media")
            .query("name", "in/k")
            .body(b"x");
        let (_, response) = session.answer(&bearing(again));
        assert!(
            response
                .text()
                .expect("text")
                .contains(r#""generation":"2""#),
            "written again"
        );
        let listing = Request::new("GET", "/storage/v1/b/b/o").query("prefix", "in/");
        let (_, response) = session.answer(&bearing(listing));
        assert!(response.text().expect("text").contains(r#""items":[{"#));
        assert!(
            response
                .text()
                .expect("text")
                .contains(r#""generation":"2""#)
        );
        assert!(
            response
                .text()
                .expect("text")
                .contains(r#""etag":"CK2EAE=""#)
        );
        let listing = Request::new("GET", "/storage/v1/b/b/o").query("prefix", "z");
        let (_, response) = session.answer(&bearing(listing));
        assert!(!response.text().expect("text").contains("items"));
        let media = Request::new("GET", "/storage/v1/b/b/o/in%2Fk").query("alt", "media");
        let (event, response) = session.answer(&bearing(media));
        assert_eq!(
            (event, response.body),
            (
                Event::Retrieved("google-cloud-storage://b/in/k".to_string()),
                b"x".to_vec()
            )
        );
        let (event, response) =
            session.answer(&bearing(Request::new("DELETE", "/storage/v1/b/b/o/in%2Fk")));
        assert_eq!(
            (event, response.status),
            (
                Event::Deleted("google-cloud-storage://b/in/k".to_string()),
                204
            )
        );
        assert!(session.objects().is_empty());
        let wrong =
            Request::new("GET", "/storage/v1/b/b/o").header("Authorization", "Bearer other");
        let (event, response) = session.answer(&wrong);
        assert_eq!(event, Event::Refused("authError".to_string()));
        assert_eq!(response.status, 401);
        assert!(
            response
                .text()
                .expect("text")
                .contains("Invalid Credentials")
        );
        let (_, response) = session.answer(&bearing(Request::new("GET", "/elsewhere")));
        assert_eq!(response.status, 404);
        let (_, response) = session.answer(&bearing(Request::new("PUT", "/storage/v1/b/b/o/k")));
        assert_eq!(response.status, 405);
        let bare = Request::new("POST", "/upload/storage/v1/b/b/o").query("uploadType", "media");
        let (_, response) = session.answer(&bearing(bare));
        assert_eq!(response.status, 400);
    }

    #[test]
    fn a_session_honors_if_generation_match_on_every_call_as_the_service_does() {
        let mut session =
            Session::new("ya29.token").with_objects([("b/k".to_string(), b"x".to_vec())].into());
        let upload = |generation: &str| {
            Request::new("POST", "/upload/storage/v1/b/b/o")
                .query("uploadType", "media")
                .query("name", "k")
                .query("ifGenerationMatch", generation)
                .body(b"y")
        };
        let at = |method: &str, name: &str, generation: &str| {
            Request::new(method, format!("/storage/v1/b/b/o/{name}"))
                .query("ifGenerationMatch", generation)
        };
        let status = |session: &mut Session, request: Request| {
            let (event, response) = session.answer(&bearing(request));
            (response.status, event)
        };
        let not_met = (412, Event::Refused("conditionNotMet".to_string()));
        let not_found = (404, Event::Refused("notFound".to_string()));
        assert_eq!(status(&mut session, upload("0")), not_met, "one is there");
        assert_eq!(status(&mut session, at("GET", "k", "2")), not_met);
        assert_eq!(status(&mut session, at("GET", "k", "0")), not_met);
        assert_eq!(status(&mut session, at("DELETE", "k", "2")), not_met);
        assert_eq!(status(&mut session, at("GET", "none", "1")), not_found);
        assert_eq!(status(&mut session, at("DELETE", "none", "1")), not_found);
        assert_eq!(status(&mut session, at("GET", "k", "1")).0, 200);
        assert_eq!(
            status(&mut session, upload("1")).0,
            200,
            "over generation 1"
        );
        assert_eq!(session.objects().get("b/k"), Some(&b"y".to_vec()));
        assert_eq!(status(&mut session, at("DELETE", "k", "1")), not_met);
        assert_eq!(status(&mut session, at("DELETE", "k", "2")).0, 204);
        assert_eq!(status(&mut session, upload("0")).0, 200, "none is there");
    }
}
