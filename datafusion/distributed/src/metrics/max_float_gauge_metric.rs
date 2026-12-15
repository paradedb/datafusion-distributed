use datafusion::physical_plan::Metric;
use datafusion::physical_plan::metrics::{CustomMetricValue, MetricBuilder, MetricValue};
use std::sync::atomic::Ordering::Relaxed;
use std::{
    any::Any,
    borrow::Cow,
    fmt::{Display, Formatter},
    sync::{Arc, atomic::AtomicU64},
};

/// Extension trait for DataFusion's metric system that adds support for a floating point Gauge
/// metric that aggregates to others using `max` instead of `sum`.
pub trait FloatGaugeMetricExt {
    fn max_float_gauge(self, name: impl Into<Cow<'static, str>>) -> MaxFloatGaugeMetric;
}

impl FloatGaugeMetricExt for MetricBuilder<'_> {
    fn max_float_gauge(self, name: impl Into<Cow<'static, str>>) -> MaxFloatGaugeMetric {
        let value = MaxFloatGaugeMetric::default();
        self.build(MetricValue::Custom {
            name: name.into(),
            value: Arc::new(value.clone()),
        });
        value
    }
}

/// Like [crate::MaxGaugeMetric], but holds an `f64`, for values such as thresholds or scores that
/// are not integers.
///
/// It starts at `-inf`, the identity of `max`, so it aggregates correctly with negative values.
/// `NaN` is never recorded.
#[derive(Debug, Clone)]
pub struct MaxFloatGaugeMetric {
    /// The IEEE 754 bits of the `f64` value, as there is no atomic float.
    bits: Arc<AtomicU64>,
}

impl Default for MaxFloatGaugeMetric {
    fn default() -> Self {
        Self::from_value(f64::NEG_INFINITY)
    }
}

impl MaxFloatGaugeMetric {
    pub fn new_metric(name: impl Into<Cow<'static, str>>, value: f64) -> Arc<Metric> {
        Arc::new(Metric::new(
            MetricValue::Custom {
                name: name.into(),
                value: Arc::new(MaxFloatGaugeMetric::from_value(value)),
            },
            None,
        ))
    }

    pub fn from_value(value: f64) -> Self {
        Self::from_bits(value.to_bits())
    }

    /// Builds the metric from the IEEE 754 bits of its value, as returned by [Self::to_bits].
    pub fn from_bits(bits: u64) -> Self {
        Self {
            bits: Arc::new(AtomicU64::new(bits)),
        }
    }

    pub fn value(&self) -> f64 {
        f64::from_bits(self.to_bits())
    }

    /// The IEEE 754 bits of the value, which is how it is carried over the wire.
    pub fn to_bits(&self) -> u64 {
        self.bits.load(Relaxed)
    }

    /// Raises the value to `n` if it is greater. `NaN` is ignored.
    pub fn set_max(&self, n: f64) {
        // `NaN > x` is false for every `x`, so `NaN` is never stored.
        let _ = self.bits.fetch_update(Relaxed, Relaxed, |current| {
            (n > f64::from_bits(current)).then_some(n.to_bits())
        });
    }
}

impl Display for MaxFloatGaugeMetric {
    /// Displays the shortest representation of the value. A value exactly representable as an
    /// `f32`, as an `f32` source widened to `f64` is, displays as that `f32`, so it does not show
    /// the digits that the widening appears to add (`0.1` rather than `0.10000000149011612`).
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let value = self.value();
        let narrowed = value as f32;
        if f64::from(narrowed) == value {
            write!(f, "{narrowed}")
        } else {
            write!(f, "{value}")
        }
    }
}

impl CustomMetricValue for MaxFloatGaugeMetric {
    fn new_empty(&self) -> Arc<dyn CustomMetricValue> {
        Arc::new(MaxFloatGaugeMetric::default())
    }

    fn aggregate(&self, other: Arc<dyn CustomMetricValue + 'static>) {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return;
        };
        self.set_max(other.value());
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    /// The value truncated towards zero, as float to integer casts saturate: negative values and
    /// `-inf` are 0.
    fn as_usize(&self) -> usize {
        self.value() as usize
    }

    fn is_eq(&self, other: &Arc<dyn CustomMetricValue>) -> bool {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return false;
        };
        other.to_bits() == self.to_bits()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_neg_infinity_and_set_max_updates() {
        let m = MaxFloatGaugeMetric::default();
        assert_eq!(m.value(), f64::NEG_INFINITY);
        m.set_max(-2.5);
        assert_eq!(m.value(), -2.5);
        m.set_max(1.25);
        assert_eq!(m.value(), 1.25);
        // Lower value should not decrease the gauge
        m.set_max(0.5);
        assert_eq!(m.value(), 1.25);
    }

    #[test]
    fn set_max_ignores_nan() {
        let m = MaxFloatGaugeMetric::from_value(3.0);
        m.set_max(f64::NAN);
        assert_eq!(m.value(), 3.0);

        let m = MaxFloatGaugeMetric::default();
        m.set_max(f64::NAN);
        assert_eq!(m.value(), f64::NEG_INFINITY);
    }

    #[test]
    fn bits_roundtrip() {
        let m = MaxFloatGaugeMetric::from_value(-0.000025);
        assert_eq!(
            MaxFloatGaugeMetric::from_bits(m.to_bits()).value(),
            -0.000025
        );
    }

    #[test]
    fn aggregate_takes_max() {
        let a = MaxFloatGaugeMetric::from_value(5.5);
        a.aggregate(Arc::new(MaxFloatGaugeMetric::from_value(3.0)));
        assert_eq!(a.value(), 5.5);

        let a = MaxFloatGaugeMetric::from_value(-3.0);
        a.aggregate(Arc::new(MaxFloatGaugeMetric::from_value(-1.0)));
        assert_eq!(a.value(), -1.0);
    }

    #[test]
    fn aggregate_from_empty_keeps_negative_values() {
        let empty = MaxFloatGaugeMetric::default().new_empty();
        empty.aggregate(Arc::new(MaxFloatGaugeMetric::from_value(-7.0)));
        let empty = empty
            .as_any()
            .downcast_ref::<MaxFloatGaugeMetric>()
            .unwrap();
        assert_eq!(empty.value(), -7.0);
    }

    #[test]
    fn display() {
        let display = |v: f64| MaxFloatGaugeMetric::from_value(v).to_string();
        assert_eq!(display(1.5), "1.5");
        assert_eq!(display(f64::from(0.1_f32)), "0.1");
        assert_eq!(display(f64::from(0.000025033638_f32)), "0.000025033638");
        assert_eq!(display(0.1), "0.1");
        assert_eq!(display(f64::NEG_INFINITY), "-inf");
    }

    #[test]
    fn as_usize_saturates() {
        let as_usize = |v: f64| MaxFloatGaugeMetric::from_value(v).as_usize();
        assert_eq!(as_usize(42.9), 42);
        assert_eq!(as_usize(-1.0), 0);
        assert_eq!(as_usize(f64::NEG_INFINITY), 0);
    }
}
