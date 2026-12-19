use std::collections::HashSet;
use std::env;
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use serde_json::{json, Value};

fn is_hex_of_len(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_non_zero_hex(s: &str) -> bool {
    s.bytes().any(|b| b != b'0')
}

fn parse_unix_nano(v: &Value) -> Option<u64> {
    if let Some(n) = v.as_u64() {
        Some(n)
    } else if let Some(s) = v.as_str() {
        s.parse::<u64>().ok()
    } else {
        None
    }
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        bail!("usage: tracing_interop_rs <otlp_json_path>");
    }

    let otlp_json_path = Path::new(&args[1]);
    let raw = fs::read_to_string(otlp_json_path)
        .with_context(|| format!("reading {}", otlp_json_path.display()))?;

    // 1. Official opentelemetry-proto serde deserialization check
    let (proto_serde_ok, proto_serde_err, proto_span_count) =
        match serde_json::from_str::<ExportTraceServiceRequest>(&raw) {
            Ok(req) => {
                let count: usize = req
                    .resource_spans
                    .iter()
                    .flat_map(|rs| rs.scope_spans.iter())
                    .map(|ss| ss.spans.len())
                    .sum();
                (true, None, count)
            }
            Err(e) => (false, Some(e.to_string()), 0),
        };

    // 2. Strict structural OTLP/JSON + parent-child span hierarchy validation
    let root: Value = serde_json::from_str(&raw)
        .with_context(|| format!("parsing JSON in {}", otlp_json_path.display()))?;

    let mut errors = Vec::new();
    let mut scope_spans_count = 0usize;
    let mut span_count = 0usize;
    let mut attr_count = 0usize;
    let mut trace_ids = HashSet::new();
    let mut span_ids = HashSet::new();
    let mut parent_links: Vec<(String, String)> = Vec::new();
    let mut root_span_count = 0usize;

    let Some(resource_spans) = root.get("resourceSpans").and_then(|v| v.as_array()) else {
        bail!("OTLP JSON missing top-level 'resourceSpans' array");
    };
    if resource_spans.is_empty() {
        errors.push("resourceSpans array is empty".to_string());
    }
    let resource_spans_count = resource_spans.len();

    for (ri, rs) in resource_spans.iter().enumerate() {
        let Some(scope_spans) = rs.get("scopeSpans").and_then(|v| v.as_array()) else {
            errors.push(format!("resourceSpans[{ri}] missing 'scopeSpans' array"));
            continue;
        };
        scope_spans_count += scope_spans.len();
        for (si, ss) in scope_spans.iter().enumerate() {
            let Some(spans) = ss.get("spans").and_then(|v| v.as_array()) else {
                errors.push(format!(
                    "resourceSpans[{ri}].scopeSpans[{si}] missing 'spans' array"
                ));
                continue;
            };
            for (spi, span) in spans.iter().enumerate() {
                span_count += 1;
                let loc = format!("resourceSpans[{ri}].scopeSpans[{si}].spans[{spi}]");

                match span.get("traceId").and_then(|v| v.as_str()) {
                    Some(tid) if is_hex_of_len(tid, 32) && is_non_zero_hex(tid) => {
                        trace_ids.insert(tid.to_string());
                    }
                    other => errors.push(format!(
                        "{loc}: invalid 32-hex non-zero traceId: {other:?}"
                    )),
                }

                let cur_span_id = match span.get("spanId").and_then(|v| v.as_str()) {
                    Some(sid) if is_hex_of_len(sid, 16) && is_non_zero_hex(sid) => {
                        span_ids.insert(sid.to_string());
                        Some(sid.to_string())
                    }
                    other => {
                        errors.push(format!(
                            "{loc}: invalid 16-hex non-zero spanId: {other:?}"
                        ));
                        None
                    }
                };

                match span.get("parentSpanId").and_then(|v| v.as_str()) {
                    Some(pid) if !pid.is_empty() => {
                        if !is_hex_of_len(pid, 16) {
                            errors.push(format!("{loc}: invalid 16-hex parentSpanId: {pid:?}"));
                        } else if let Some(sid) = &cur_span_id {
                            parent_links.push((sid.clone(), pid.to_string()));
                        }
                    }
                    _ => {
                        root_span_count += 1;
                    }
                }

                match span.get("name").and_then(|v| v.as_str()) {
                    Some(n) if !n.is_empty() => {}
                    _ => errors.push(format!("{loc}: missing or empty 'name'")),
                }

                let start_ns = span.get("startTimeUnixNano").and_then(parse_unix_nano);
                let end_ns = span.get("endTimeUnixNano").and_then(parse_unix_nano);
                match (start_ns, end_ns) {
                    (Some(s), Some(e)) => {
                        if e < s {
                            errors.push(format!(
                                "{loc}: endTimeUnixNano ({e}) < startTimeUnixNano ({s})"
                            ));
                        }
                    }
                    _ => errors.push(format!(
                        "{loc}: invalid startTimeUnixNano/endTimeUnixNano ({start_ns:?}, {end_ns:?})"
                    )),
                }

                if let Some(attrs) = span.get("attributes").and_then(|v| v.as_array()) {
                    for (ai, attr) in attrs.iter().enumerate() {
                        attr_count += 1;
                        let key_ok = attr
                            .get("key")
                            .and_then(|v| v.as_str())
                            .is_some_and(|k| !k.is_empty());
                        let val_obj = attr.get("value").and_then(|v| v.as_object());
                        let has_any_value = val_obj.is_some_and(|m| {
                            m.contains_key("stringValue")
                                || m.contains_key("intValue")
                                || m.contains_key("doubleValue")
                                || m.contains_key("boolValue")
                                || m.contains_key("arrayValue")
                                || m.contains_key("kvlistValue")
                                || m.contains_key("bytesValue")
                        });
                        if !key_ok || !has_any_value {
                            errors.push(format!(
                                "{loc}.attributes[{ai}]: malformed OTLP KeyValue"
                            ));
                        }
                    }
                }

                if let Some(status) = span.get("status").and_then(|v| v.as_object()) {
                    let code_ok = match status.get("code") {
                        Some(Value::Number(n)) => n.as_u64().is_some_and(|c| c <= 2),
                        Some(Value::String(s)) => matches!(
                            s.as_str(),
                            "STATUS_CODE_UNSET" | "STATUS_CODE_OK" | "STATUS_CODE_ERROR"
                        ),
                        None => true,
                        _ => false,
                    };
                    if !code_ok {
                        errors.push(format!(
                            "{loc}.status: invalid status code {:?}",
                            status.get("code")
                        ));
                    }
                }
            }
        }
    }

    if span_count == 0 {
        errors.push("OTLP JSON contains 0 spans".to_string());
    }
    if trace_ids.len() != 1 {
        errors.push(format!(
            "expected all spans to share 1 traceId, found {}",
            trace_ids.len()
        ));
    }
    if root_span_count != 1 {
        errors.push(format!(
            "expected exactly 1 root span (empty parentSpanId), found {root_span_count}"
        ));
    }

    let mut parent_links_valid = true;
    for (child_id, parent_id) in &parent_links {
        if !span_ids.contains(parent_id) {
            parent_links_valid = false;
            errors.push(format!(
                "span {child_id} references unknown parentSpanId {parent_id}"
            ));
        }
    }

    let ok = errors.is_empty() && proto_serde_ok;
    let report = json!({
        "command": "validate-tracing",
        "status": if ok { "ok" } else { "failed" },
        "proto_serde_ok": proto_serde_ok,
        "proto_serde_error": proto_serde_err,
        "proto_span_count": proto_span_count,
        "resource_spans": resource_spans_count,
        "scope_spans": scope_spans_count,
        "span_count": span_count,
        "root_span_count": root_span_count,
        "parent_link_count": parent_links.len(),
        "parent_links_valid": parent_links_valid,
        "unique_trace_ids": trace_ids.len(),
        "attribute_count": attr_count,
        "errors": errors,
    });
    println!("{}", serde_json::to_string_pretty(&report)?);

    if !ok {
        bail!(
            "validate-tracing failed (proto_serde_ok={proto_serde_ok}, errors={})",
            errors.len()
        );
    }
    Ok(())
}
