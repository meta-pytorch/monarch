/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Configuration keys for hyperactor telemetry.
//!
//! This module defines configuration attributes for telemetry features including
//! OpenTelemetry tracing/metrics, recorder output, and file logging.

use std::str::FromStr;
use std::time::Duration;

use hyperactor_config::CONFIG;
use hyperactor_config::ConfigAttr;
use hyperactor_config::attrs::declare_attrs;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::filter::Targets;

/// Internal and HTTP-client targets suppressed by default so OTLP export does
/// not feed its own transport logs back into tracing sinks.
///
/// Targets match by string prefix, so `hyper::` and `h2::` include `::` to
/// avoid matching `hyperactor`.
pub(crate) const SUPPRESSED_INTERNAL_TARGETS: [&str; 7] = [
    "hyperactor_telemetry",
    "message",
    "opentelemetry",
    "hyper::",
    "hyper_util",
    "reqwest",
    "h2::",
];

declare_attrs! {
    /// Enable OTLP export of logs and spans.
    /// When true (default), logs and spans are exported if an OTLP endpoint is configured.
    @meta(CONFIG = ConfigAttr::new(
        Some("ENABLE_OTEL_TRACING".to_string()),
        Some("enable_otel_tracing".to_string()),
    ))
    pub attr ENABLE_OTEL_TRACING: bool = true;

    /// Enable the OpenTelemetry meter provider.
    /// When true (default), metrics are exported to the distributed telemetry
    /// table and, if an OTLP endpoint is configured, over OTLP.
    @meta(CONFIG = ConfigAttr::new(
        Some("ENABLE_OTEL_METRICS".to_string()),
        Some("enable_otel_metrics".to_string()),
    ))
    pub attr ENABLE_OTEL_METRICS: bool = true;

    /// Enable the recorder tracing layer.
    /// When true (default), recorder output is enabled.
    @meta(CONFIG = ConfigAttr::new(
        Some("ENABLE_RECORDER_TRACING".to_string()),
        Some("enable_recorder_tracing".to_string()),
    ))
    pub attr ENABLE_RECORDER_TRACING: bool = true;

    /// Log filter for Monarch tracing sinks, using
    /// `tracing_subscriber::filter::Targets` syntax (for example `"info"`,
    /// `"debug"`, or `"warn,log_events=info"`).
    /// Defaults to `"info"` when unset or empty (`OtlpLogSink` caps
    /// `log_events` at `"warn"` unless `log_events` is explicitly configured).
    @meta(CONFIG = ConfigAttr::new(
        Some("MONARCH_FILE_LOG".to_string()),
        Some("file_log_level".to_string()),
    ))
    pub attr MONARCH_FILE_LOG_LEVEL: String = String::new();

    /// OpenTelemetry metric export interval.
    @meta(CONFIG = ConfigAttr::new(
        Some("OTEL_METRIC_EXPORT_INTERVAL".to_string()),
        Some("otel_metric_export_interval".to_string()),
    ))
    pub attr OTEL_METRIC_EXPORT_INTERVAL: Duration = Duration::from_secs(1);

    // Suffix to append to log filenames for test isolation
    @meta(CONFIG = ConfigAttr::new(
        Some("MONARCH_LOG_SUFFIX".to_string()),
        Some("monarch_log_suffix".to_string()),
    ))
    pub attr MONARCH_LOG_SUFFIX: String = String::new();
}

fn parse_targets_spec(spec: &str) -> Result<Targets, anyhow::Error> {
    if let Some(directive) = spec.split(',').find(|d| {
        d.split_once('=').map_or_else(
            || d.is_empty() || LevelFilter::from_str(d).is_err(),
            |(target, level)| target.trim().is_empty() || level.is_empty(),
        )
    }) {
        anyhow::bail!("invalid directive {directive:?}: expected a log level or target=level");
    }
    Targets::from_str(spec).map_err(Into::into)
}

/// Parse `MONARCH_FILE_LOG_LEVEL` using `tracing_subscriber::filter::Targets`
/// syntax, falling back to `default_spec` when unset, empty, or invalid.
///
/// Bare directives without `=` must be valid `LevelFilter` values so typos like
/// `"warnn"` fall back to `default_spec` instead of being parsed by
/// `Targets::from_str` as a target-only `TRACE` directive.
pub(crate) fn parse_file_log_targets(default_spec: &str) -> Targets {
    hyperactor_config::global::try_get_cloned(MONARCH_FILE_LOG_LEVEL)
        .as_deref()
        .map(str::trim)
        .filter(|spec| !spec.is_empty())
        .and_then(|spec| {
            parse_targets_spec(spec)
                .inspect_err(|e| {
                    eprintln!(
                        "[telemetry] invalid MONARCH_FILE_LOG {spec:?}: {e}; \
                         falling back to default {default_spec:?}"
                    );
                })
                .ok()
        })
        .unwrap_or_else(|| {
            Targets::from_str(default_spec)
                .expect("default log filter must be valid Targets syntax")
        })
}

/// Build a `Targets` filter for tracing sinks.
///
/// Parses `MONARCH_FILE_LOG_LEVEL` as `Targets` (defaulting to `"info"`) and
/// disables noisy internal targets (`hyperactor_telemetry`, `message`,
/// `execution`, `opentelemetry`) and the HTTP client stack used by OTLP export
/// (`hyper`, `hyper_util`, `reqwest`, `h2`), whose logs would otherwise be
/// exported over the same client.
pub(crate) fn get_tracing_targets() -> Targets {
    parse_file_log_targets("info")
        .with_target("execution", LevelFilter::OFF)
        .with_targets(SUPPRESSED_INTERNAL_TARGETS.map(|target| (target, LevelFilter::OFF)))
}

#[cfg(test)]
mod tests {
    use tracing::Level;

    use super::*;
    use crate::sinks::glog::GlogSink;
    use crate::trace_dispatcher::TraceEventDispatcher;
    use crate::trace_dispatcher::TraceEventSink;

    #[test]
    fn http_client_targets_are_off() {
        let _lock = hyperactor_config::global::lock();
        let targets = get_tracing_targets();
        for target in [
            "hyper::proto::h1::conn",
            "hyper_util::client::legacy::pool",
            "reqwest::connect",
            "h2::codec::framed_write",
        ] {
            assert!(
                !targets.would_enable(target, &Level::ERROR),
                "{target} should be off at every level"
            );
        }
    }

    #[test]
    fn hyperactor_targets_are_not_caught_by_hyper_filter() {
        let _lock = hyperactor_config::global::lock();
        let targets = get_tracing_targets();
        for target in ["hyperactor::proc", "hyperactor_mesh::proc_mesh"] {
            assert!(
                targets.would_enable(target, &Level::INFO),
                "{target} should keep the default INFO level"
            );
        }
    }

    #[test]
    fn parse_file_log_targets_rejects_typos_and_accepts_valid_specs() {
        let lock = hyperactor_config::global::lock();

        for invalid_spec in [
            "warnn",
            "inf",
            "warnn,log_events=info",
            "info,",
            "=info",
            "log_events=",
            "info,log_events=notalevel",
        ] {
            let _guard = lock.override_key(MONARCH_FILE_LOG_LEVEL, invalid_spec.to_string());

            let parsed = parse_file_log_targets("info");
            assert_eq!(
                parsed.default_level(),
                Some(LevelFilter::INFO),
                "{invalid_spec:?} should fall back to default INFO"
            );
            assert!(parsed.would_enable("hyperactor::proc", &Level::INFO));
            assert!(!parsed.would_enable("hyperactor::proc", &Level::DEBUG));
            assert!(
                !parsed.would_enable(invalid_spec, &Level::TRACE),
                "{invalid_spec:?} must not be treated as a bare TRACE target"
            );

            let tracing_targets = get_tracing_targets();
            assert_eq!(tracing_targets.default_level(), Some(LevelFilter::INFO));
            assert!(tracing_targets.would_enable("hyperactor::proc", &Level::INFO));
            assert!(!tracing_targets.would_enable("hyperactor::proc", &Level::DEBUG));
            assert!(!tracing_targets.would_enable("hyper::proto::h1::conn", &Level::ERROR));

            let glog_sink = GlogSink::new(Box::new(std::io::sink()), None, "info");
            let glog_targets = glog_sink.target_filter().unwrap();
            assert_eq!(glog_targets.default_level(), Some(LevelFilter::INFO));
            assert!(glog_targets.would_enable("hyperactor::proc", &Level::INFO));
            assert!(!glog_targets.would_enable("hyperactor::proc", &Level::DEBUG));
            assert!(!glog_targets.would_enable("log_events", &Level::ERROR));
            assert_eq!(
                TraceEventDispatcher::derive_max_level(&[Box::new(glog_sink)]),
                Some(LevelFilter::INFO),
                "{invalid_spec:?} must not raise global max_level to TRACE or drop to OFF"
            );
        }

        // Valid bare level (case-insensitive).
        {
            let _guard = lock.override_key(MONARCH_FILE_LOG_LEVEL, "WARN".to_string());
            let targets = get_tracing_targets();
            assert_eq!(targets.default_level(), Some(LevelFilter::WARN));
            assert!(!targets.would_enable("hyperactor::proc", &Level::INFO));
            assert!(targets.would_enable("hyperactor::proc", &Level::WARN));
        }

        // Valid multi-target and explicit target=level specs.
        {
            let _guard =
                lock.override_key(MONARCH_FILE_LOG_LEVEL, "warn,log_events=info".to_string());
            let targets = get_tracing_targets();
            assert!(!targets.would_enable("hyperactor::proc", &Level::INFO));
            assert!(targets.would_enable("hyperactor::proc", &Level::WARN));
            assert!(targets.would_enable("log_events", &Level::INFO));
            assert!(!targets.would_enable("log_events", &Level::DEBUG));
        }
        {
            let _guard =
                lock.override_key(MONARCH_FILE_LOG_LEVEL, "hyperactor::proc=debug".to_string());
            let targets = get_tracing_targets();
            assert_eq!(targets.default_level(), None);
            assert!(targets.would_enable("hyperactor::proc", &Level::DEBUG));
            assert!(!targets.would_enable("hyperactor::proc", &Level::TRACE));
            assert!(!targets.would_enable("other_crate", &Level::ERROR));

            let glog_sink = GlogSink::new(Box::new(std::io::sink()), None, "info");
            assert_eq!(
                TraceEventDispatcher::derive_max_level(&[Box::new(glog_sink)]),
                Some(LevelFilter::DEBUG)
            );
        }
        {
            let _guard = lock.override_key(MONARCH_FILE_LOG_LEVEL, "hyperactor=trace".to_string());
            let targets = get_tracing_targets();
            assert_eq!(targets.default_level(), None);
            assert!(targets.would_enable("hyperactor::proc", &Level::TRACE));
            assert!(!targets.would_enable("other_crate", &Level::ERROR));
        }
        {
            let _guard =
                lock.override_key(MONARCH_FILE_LOG_LEVEL, "debug,log_events=debug".to_string());
            let targets = get_tracing_targets();
            assert!(targets.would_enable("hyperactor::proc", &Level::DEBUG));
            assert!(targets.would_enable("log_events", &Level::DEBUG));
        }
        {
            let _guard =
                lock.override_key(MONARCH_FILE_LOG_LEVEL, "info,log_events=off".to_string());
            let targets = get_tracing_targets();
            assert!(targets.would_enable("hyperactor::proc", &Level::INFO));
            assert!(!targets.would_enable("log_events", &Level::ERROR));
        }
    }
}
