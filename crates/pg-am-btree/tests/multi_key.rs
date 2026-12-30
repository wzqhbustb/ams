use pg_am_btree::key::{
    decode_f32, decode_f64, decode_key, encode_composite_key, encode_f32, encode_f64,
};
use pg_am_heap::tuple::{ColumnType, Datum};
use proptest::prelude::*;

fn null_last_cmp<T: Ord>(left: &Option<T>, right: &Option<T>) -> std::cmp::Ordering {
    match (left, right) {
        (Some(left), Some(right)) => left.cmp(right),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn pair_cmp<T: Ord, U: Ord>(
    left: &(Option<T>, Option<U>),
    right: &(Option<T>, Option<U>),
) -> std::cmp::Ordering {
    null_last_cmp(&left.0, &right.0).then_with(|| null_last_cmp(&left.1, &right.1))
}

#[test]
fn composite_order_matches_column_by_column_comparison() {
    let text = |s: &str| Some(Datum::Text(s.to_string()));
    assert!(
        encode_composite_key(&[text("aa"), text("b")]).unwrap()
            < encode_composite_key(&[text("b"), text("aa")]).unwrap()
    );
    assert!(
        encode_composite_key(&[text("a"), text("b")]).unwrap()
            < encode_composite_key(&[text("aa"), text("a")]).unwrap()
    );
    assert!(
        encode_composite_key(&[Some(Datum::Int8(1)), Some(Datum::Int8(2))]).unwrap()
            < encode_composite_key(&[Some(Datum::Int8(1)), Some(Datum::Int8(3))]).unwrap()
    );
    assert!(
        encode_composite_key(&[Some(Datum::Int8(1)), Some(Datum::Int8(2))]).unwrap()
            < encode_composite_key(&[Some(Datum::Int8(2)), Some(Datum::Int8(1))]).unwrap()
    );
    assert!(
        encode_composite_key(&[Some(Datum::Int8(1)), Some(Datum::Int8(1))]).unwrap()
            < encode_composite_key(&[Some(Datum::Int8(2)), Some(Datum::Int8(1))]).unwrap()
    );
}

#[test]
fn composite_null_sorts_last_and_zero_bytes_are_escaped() {
    let with_null = encode_composite_key(&[Some(Datum::Text("a".into())), None]).unwrap();
    let with_empty =
        encode_composite_key(&[Some(Datum::Text("a".into())), Some(Datum::Text("".into()))])
            .unwrap();
    assert!(with_empty < with_null);
    let with_zero = encode_composite_key(&[Some(Datum::Bytea(vec![0, 0xFF, 0]))]).unwrap();
    assert_eq!(
        with_zero,
        vec![0x00, 0x00, 0xFF, 0xFF, 0x00, 0xFF, 0x00, 0x00]
    );
}

#[test]
fn float_keys_handle_zero_nan_and_infinities() {
    assert_eq!(encode_f32(-0.0), encode_f32(0.0));
    assert_eq!(encode_f64(-0.0), encode_f64(0.0));
    assert!(encode_f32(f32::NEG_INFINITY) < encode_f32(-1.0));
    assert!(encode_f32(-1.0) < encode_f32(0.0));
    assert!(encode_f32(0.0) < encode_f32(1.0));
    assert!(encode_f32(1.0) < encode_f32(f32::INFINITY));
    assert!(encode_f32(f32::INFINITY) < encode_f32(f32::NAN));
    assert!(decode_f32(encode_f32(f32::NAN)).is_nan());
    assert!(decode_f64(encode_f64(f64::NAN)).is_nan());
}

#[test]
fn new_primitive_types_roundtrip() {
    for (ty, datum) in [
        (ColumnType::Bool, Datum::Bool(true)),
        (ColumnType::Float4, Datum::Float4(1.5)),
        (ColumnType::Float8, Datum::Float8(-2.5)),
        (
            ColumnType::Timestamptz,
            Datum::Timestamptz(1_700_000_000_000_000),
        ),
    ] {
        let bytes = pg_am_btree::encode_key(&datum).unwrap();
        assert_eq!(decode_key(ty, &bytes).unwrap(), datum);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn composite_text_and_integer_order_matches_native(
        left in (any::<Option<String>>(), any::<Option<i64>>()),
        right in (any::<Option<String>>(), any::<Option<i64>>()),
    ) {
        let left_values = [
            left.0.clone().map(Datum::Text),
            left.1.map(Datum::Int8),
        ];
        let right_values = [
            right.0.clone().map(Datum::Text),
            right.1.map(Datum::Int8),
        ];
        prop_assert_eq!(
            encode_composite_key(&left_values).unwrap().cmp(&encode_composite_key(&right_values).unwrap()),
            pair_cmp(&left, &right)
        );
    }

    #[test]
    fn composite_binary_and_integer_order_matches_native(
        left in (any::<Option<Vec<u8>>>(), any::<Option<i64>>()),
        right in (any::<Option<Vec<u8>>>(), any::<Option<i64>>()),
    ) {
        let left_values = [
            left.0.clone().map(Datum::Bytea),
            left.1.map(Datum::Int8),
        ];
        let right_values = [
            right.0.clone().map(Datum::Bytea),
            right.1.map(Datum::Int8),
        ];
        prop_assert_eq!(
            encode_composite_key(&left_values).unwrap().cmp(&encode_composite_key(&right_values).unwrap()),
            pair_cmp(&left, &right)
        );
    }
}
