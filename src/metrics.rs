use std::time::Duration;

use axum::http::Method;
use prometheus::{HistogramVec, IntCounterVec, IntGaugeVec, Opts, Registry, TextEncoder, histogram_opts};

pub struct Metrics {
    registry: Registry,
    requests: IntCounterVec,
    duration: HistogramVec,
    received: IntCounterVec,
    sent: IntCounterVec,
    in_flight: IntGaugeVec,
}

impl Default for Metrics {
    fn default() -> Self {
        let registry = Registry::new();
        let counter = |name: &str, help: &str, labels: &[&str]| {
            let metric = IntCounterVec::new(Opts::new(name, help), labels).expect("valid metric");
            registry.register(Box::new(metric.clone())).expect("unique metric");
            metric
        };
        let requests =
            counter("shelfgate_http_requests_total", "Finished requests.", &["protocol", "method", "status"]);
        let received =
            counter("shelfgate_http_request_bytes_total", "Request body bytes announced.", &["protocol"]);
        let sent =
            counter("shelfgate_http_response_bytes_total", "Response body bytes announced.", &["protocol"]);
        let duration = HistogramVec::new(
            histogram_opts!(
                "shelfgate_http_request_duration_seconds",
                "Time until the response headers are ready, which for uploads includes storing the data.",
                prometheus::exponential_buckets(0.001, 4.0, 10).expect("valid buckets")
            ),
            &["protocol", "method"],
        )
        .expect("valid metric");
        registry.register(Box::new(duration.clone())).expect("unique metric");
        let in_flight = IntGaugeVec::new(
            Opts::new("shelfgate_http_requests_in_flight", "Requests being handled."),
            &["protocol"],
        )
        .expect("valid metric");
        registry.register(Box::new(in_flight.clone())).expect("unique metric");
        Self { registry, requests, duration, received, sent, in_flight }
    }
}

/// Counts a request as in flight until dropped, also when the client disconnects.
pub struct InFlight(prometheus::IntGauge);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.dec();
    }
}

impl Metrics {
    pub fn begin(&self, protocol: &str) -> InFlight {
        let gauge = self.in_flight.with_label_values(&[protocol]);
        gauge.inc();
        InFlight(gauge)
    }

    pub fn finish(
        &self,
        protocol: &str,
        method: &Method,
        status: u16,
        time: Duration,
        received: u64,
        sent: u64,
    ) {
        // Clients choose the method, so an unknown one must not create a new series.
        let method = match *method {
            Method::GET | Method::HEAD | Method::PUT | Method::POST | Method::DELETE | Method::PATCH => {
                method.as_str()
            }
            _ => "other",
        };
        self.requests.with_label_values(&[protocol, method, &status.to_string()]).inc();
        self.duration.with_label_values(&[protocol, method]).observe(time.as_secs_f64());
        self.received.with_label_values(&[protocol]).inc_by(received);
        self.sent.with_label_values(&[protocol]).inc_by(sent);
    }

    pub fn render(&self) -> String {
        TextEncoder::new().encode_to_string(&self.registry.gather()).unwrap_or_default()
    }
}
