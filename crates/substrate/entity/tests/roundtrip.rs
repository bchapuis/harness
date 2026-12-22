//! Codec round trips of the values entity puts on the wire (§6, §3.2): a silent
//! change to any of them would corrupt routing or replies.

use std::fmt::Debug;

use actor::CallError;
use actor::NodeId;
use entity::EntityError;
use entity::EntityId;
use entity::Seq;
use serde::Serialize;
use serde::de::DeserializeOwned;

fn assert_round_trips<T: Serialize + DeserializeOwned + PartialEq + Debug>(cases: &[T]) {
    for case in cases {
        let bytes = serde_json::to_vec(case).expect("encode");
        let back: T = serde_json::from_slice(&bytes).expect("decode");
        assert_eq!(&back, case);
    }
}

#[test]
fn wire_types_round_trip() {
    assert_round_trips(&[EntityId::new("bank.Account", "account/42")]);
    assert_round_trips(&[0, 1, 2, 256, u64::MAX].map(Seq::new));
    assert_round_trips(&[
        EntityError::Call(CallError::Unreachable),
        EntityError::Call(CallError::Timeout),
        EntityError::Call(CallError::Serialization("boom".into())),
        EntityError::Call(CallError::Unhandled),
        EntityError::NotLeader(NodeId::new(7)),
        EntityError::Unavailable("quorum lost".into()),
    ]);
}

/// The SQL facet's results and errors ride inside a handler's reply (entity-facets
/// §5.3).
#[cfg(feature = "sql")]
#[test]
fn sql_reply_types_round_trip() {
    use entity::facet::QueryResult;
    use entity::facet::SqlError;
    use entity::facet::SqlValue;

    assert_round_trips(&[
        SqlValue::Null,
        SqlValue::Integer(0),
        SqlValue::Integer(i64::MIN),
        SqlValue::Integer(i64::MAX),
        SqlValue::Real(0.0),
        SqlValue::Real(-1.5e300),
        SqlValue::Text(String::new()),
        SqlValue::Text("naïve ünïcode".into()),
        SqlValue::Blob(Vec::new()),
        SqlValue::Blob(vec![0, 255, 1, 254]),
    ]);
    assert_round_trips(&[QueryResult {
        columns: vec!["name".into(), "cents".into()],
        rows: vec![
            vec![SqlValue::Text("a".into()), SqlValue::Integer(250)],
            vec![SqlValue::Null, SqlValue::Real(0.5)],
        ],
    }]);
    assert_round_trips(&[
        SqlError::Statement("no such table: entries".into()),
        SqlError::RolledBack("UNIQUE constraint failed".into()),
        SqlError::DatabaseTooLarge { cap: 64 << 20 },
        SqlError::TransactionTooLarge {
            bytes: 5 << 20,
            cap: 4 << 20,
        },
    ]);
}
