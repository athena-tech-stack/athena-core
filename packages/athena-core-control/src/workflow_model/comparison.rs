use std::cmp::Ordering;
use std::collections::HashMap;

use super::{ExpressionOperator, LogicalValue};

impl ExpressionOperator {
    /// Evaluate a workflow comparison on validated, hydrated control values.
    pub fn evaluate_comparison(
        self,
        left: &LogicalValue,
        right: &LogicalValue,
    ) -> Result<bool, String> {
        let order = || {
            scalar_order(left, right)
                .ok_or_else(|| format!("Workflow expression {self:?} requires comparable operands"))
        };
        Ok(match self {
            Self::Equal => equal(left, right),
            Self::NotEqual => !equal(left, right),
            Self::LessThan => order()?.is_lt(),
            Self::LessThanOrEqual => order()?.is_le(),
            Self::GreaterThan => order()?.is_gt(),
            Self::GreaterThanOrEqual => order()?.is_ge(),
        })
    }
}

fn equal(left: &LogicalValue, right: &LogicalValue) -> bool {
    use LogicalValue::*;
    match (left, right) {
        (Null, Null) => true,
        (List(a), List(b)) => a.len() == b.len() && a.iter().zip(b).all(|(x, y)| equal(x, y)),
        (Object(a), Object(b)) if a.len() == b.len() => {
            let by_name: HashMap<_, _> = b.iter().map(|f| (f.name.as_str(), &f.value)).collect();
            a.iter().all(|f| {
                by_name
                    .get(f.name.as_str())
                    .is_some_and(|v| equal(&f.value, v))
            })
        }
        _ => scalar_order(left, right) == Some(Ordering::Equal),
    }
}

fn scalar_order(left: &LogicalValue, right: &LogicalValue) -> Option<Ordering> {
    use LogicalValue::*;
    match (left, right) {
        (Integer(a), Integer(b)) => Some(integer_order(a, b)),
        (Integer(a), Float(b)) => Some(integer_float_order(a, *b)),
        (Float(a), Integer(b)) => Some(integer_float_order(b, *a).reverse()),
        (Float(a), Float(b)) => a.partial_cmp(b),
        (String(a), String(b)) => Some(a.cmp(b)),
        (Bool(a), Bool(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

// Canonical decimal integers have no leading zeroes or negative zero.
fn integer_order(a: &str, b: &str) -> Ordering {
    let negative_a = a.starts_with('-');
    let magnitude = || a.len().cmp(&b.len()).then_with(|| a.cmp(b));
    match (negative_a, b.starts_with('-')) {
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (true, true) => magnitude().reverse(),
        (false, false) => magnitude(),
    }
}

fn integer_float_order(integer: &str, float: f64) -> Ordering {
    // Fixed-point formatting of the integral part yields its exact decimal
    // digits, even above u64::MAX. Normalize both signs of floating zero.
    let truncated = float.trunc();
    let order = if truncated == 0.0 {
        integer_order(integer, "0")
    } else {
        integer_order(integer, &format!("{truncated:.0}"))
    };
    order.then_with(|| {
        0.0_f64
            .partial_cmp(&float.fract())
            .expect("finite workflow float")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orders_integer_and_float_by_exact_value_in_both_directions() {
        for (integer, float, expected) in [
            ("0", -0.0, Ordering::Equal),
            ("0", f64::from_bits(1), Ordering::Less),
            ("0", -f64::from_bits(1), Ordering::Greater),
            ("-10", -10.5, Ordering::Greater),
            ("-9007199254740993", -9007199254740992.0, Ordering::Less),
            ("18446744073709551616", 2_f64.powi(64), Ordering::Equal),
            ("18446744073709551617", 2_f64.powi(64), Ordering::Greater),
        ] {
            let a = LogicalValue::integer(integer).unwrap();
            let b = LogicalValue::Float(float);
            assert_eq!(scalar_order(&a, &b), Some(expected));
            assert_eq!(scalar_order(&b, &a), Some(expected.reverse()));
        }
        let huge = LogicalValue::integer("9".repeat(400)).unwrap();
        let larger = LogicalValue::integer(format!("1{}", "0".repeat(400))).unwrap();
        assert_eq!(scalar_order(&huge, &larger), Some(Ordering::Less));
        assert_eq!(
            scalar_order(&huge, &LogicalValue::Float(f64::MAX)),
            Some(Ordering::Greater)
        );
    }
}
