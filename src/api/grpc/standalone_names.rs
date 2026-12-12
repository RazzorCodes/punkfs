//! Standalone servers have no Store catalog. Keep just the names whose GUIDs
//! this owner has returned. These are locators, never identity proofs; the
//! backing fd is checked even on an exact hit. No scan of the backing tree.
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

#[derive(Default)]
pub(super) struct Names(HashMap<PathBuf, String>);
impl Names {
    pub(super) fn observe(&mut self, path: &str, guid: &str) {
        self.0.insert(path.into(), guid.into());
    }
    pub(super) fn locate(&self, guid: &str) -> Option<String> {
        self.0
            .iter()
            .find(|(_, g)| g.as_str() == guid)
            .and_then(|(p, _)| p.to_str().map(str::to_owned))
    }
    pub(super) fn remove(&mut self, path: &str) {
        self.0.remove(Path::new(path));
    }
    pub(super) fn renamed(&mut self, old: &Path, new: &Path, exchange: bool) {
        let join = |base: &Path, rest: &Path| {
            if rest.as_os_str().is_empty() {
                base.to_owned()
            } else {
                base.join(rest)
            }
        };
        let mut moved = Vec::new();
        self.0.retain(|path, guid| {
            if let Ok(rest) = path.strip_prefix(old) {
                moved.push((join(new, rest), guid.clone()));
                false
            } else if let Ok(rest) = path.strip_prefix(new) {
                if exchange {
                    moved.push((join(old, rest), guid.clone()));
                }
                false
            } else {
                true
            }
        });
        self.0.extend(moved);
    }
}
