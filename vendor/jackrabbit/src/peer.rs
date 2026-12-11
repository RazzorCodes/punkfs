use std::collections::BTreeSet;

/// Stable identity and advertised types, independent of transport address.
/// All peers may publish; a peer with no subscriptions only publishes.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "jackrabbit-tcp",
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct Peer {
    pub id: String,
    pub types: BTreeSet<String>,
}

impl Peer {
    pub fn new<'a>(id: &str, types: impl IntoIterator<Item = &'a str>) -> Self {
        Self {
            id: id.into(),
            types: types.into_iter().map(String::from).collect(),
        }
    }

    pub fn accepts(&self, kind: &str) -> bool {
        self.types.contains(kind)
    }
}
