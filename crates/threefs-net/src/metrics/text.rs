//! The text format of Prometheus, version 0.0.4.

use std::fmt::{Display, Write};

/// How a number behaves over time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Only grows, and starts again at zero with the process.
    Counter,
    Gauge,
    Histogram,
}

/// Collects one scrape. All samples of a metric must directly follow its
/// [`Self::family`], and each name may appear once.
#[derive(Debug, Default)]
pub struct Exposition {
    text: String,
    name: String,
}

impl Exposition {
    /// Start a metric. Names of counters end in `_total`, and units are base
    /// units such as seconds and bytes.
    pub fn family(&mut self, name: &str, kind: Kind, help: &str) {
        debug_assert!(
            !self.text.contains(&format!("# TYPE {name} ")),
            "{name} appears twice"
        );
        let kind = match kind {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Histogram => "histogram",
        };
        let help = help.replace('\\', "\\\\").replace('\n', "\\n");
        name.clone_into(&mut self.name);
        self.put(format_args!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
    }

    pub fn sample(&mut self, labels: &[(&str, &str)], value: impl Display) {
        self.line("", labels, None, value);
    }

    /// A metric with one sample and no labels.
    pub fn metric(&mut self, name: &str, kind: Kind, help: &str, value: impl Display) {
        self.family(name, kind, help);
        self.sample(&[], value);
    }

    /// Bucket `n` counts up to 2^n microseconds, and the last one the rest.
    pub(super) fn histogram(&mut self, labels: &[(&str, &str)], buckets: &[u64], nanos: u64) {
        let mut total = 0;
        for (n, count) in buckets.iter().enumerate() {
            total += count;
            let end = match n + 1 == buckets.len() {
                true => "+Inf".to_owned(),
                false => ((1_u64 << n) as f64 / 1e6).to_string(),
            };
            self.line("_bucket", labels, Some(("le", &end)), total);
        }
        self.line("_sum", labels, None, nanos as f64 / 1e9);
        self.line("_count", labels, None, total);
    }

    #[must_use]
    pub fn finish(self) -> String {
        self.text
    }

    fn put(&mut self, text: std::fmt::Arguments<'_>) {
        self.text.write_fmt(text).expect("writing to a string");
    }

    fn line(
        &mut self,
        suffix: &str,
        labels: &[(&str, &str)],
        last: Option<(&str, &str)>,
        value: impl Display,
    ) {
        self.text.push_str(&self.name);
        self.text.push_str(suffix);
        let mut open = '{';
        for (name, value) in labels.iter().copied().chain(last) {
            self.put(format_args!("{open}{name}=\""));
            for c in value.chars() {
                match c {
                    '\\' => self.text.push_str("\\\\"),
                    '"' => self.text.push_str("\\\""),
                    '\n' => self.text.push_str("\\n"),
                    _ => self.text.push(c),
                }
            }
            self.text.push('"');
            open = ',';
        }
        if open == ',' {
            self.text.push('}');
        }
        self.put(format_args!(" {value}\n"));
    }
}
