//! A small owned record for the hot path. Build the JSON fields on the writer,
//! not on the filesystem or Tokio thread. Never enqueue a payload or handle.
use super::*;

#[derive(Default)]
pub(crate) struct CompletionFields {
    pub path: Option<String>,
    pub guid: Option<String>,
    pub peer_node: Option<String>,
    pub bytes: Option<u64>,
    pub entry_count: Option<u64>,
    pub xattr_count: Option<u64>,
    pub errno: Option<i32>,
    pub grpc_code: Option<tonic::Code>,
}

pub(super) struct Completed {
    ctx: OperationContext,
    end: SystemTime,
    elapsed: Duration,
    stage: &'static str,
    operation: &'static str,
    result: &'static str,
    node: String,
    fields: CompletionFields,
}

impl Completed {
    // Subject/actor strings are shared, but a queued operation can outlive its caller.
    // All other fields are fixed-size. Bound the owned/shared strings before enqueue.
    fn fits(&self) -> bool {
        let subject = self.ctx.subject.as_deref();
        let identity = subject.and_then(|s| s.identity.get());
        let lengths = [
            Some(&self.node),
            self.fields.peer_node.as_ref(),
            self.fields.path.as_ref(),
            self.fields.guid.as_ref(),
            subject.and_then(|s| s.path.get()),
            subject.and_then(|s| s.destination.get()),
            identity.map(|(g, _)| g),
            identity.map(|(_, n)| n),
        ];
        lengths
            .into_iter()
            .flatten()
            .map(String::capacity)
            .sum::<usize>()
            + self.ctx.actor.as_ref().map_or(0, |a| a.node.len())
            <= MAX_EVENT_BYTES
    }
    pub(super) fn into_event(self, service: &str) -> Event {
        let mut event = Event::new(Severity::Info, "operation.completed", "operation completed")
            .with_context(&self.ctx, self.operation);
        event.timestamp_unix_ms = self
            .end
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        event.service = service.into();
        let f = &mut event.fields;
        f.insert("stage".into(), self.stage.into());
        f.insert("node".into(), self.node.into());
        f.insert("result".into(), self.result.into());
        f.insert(
            "duration_us".into(),
            (self.elapsed.as_micros().min(u64::MAX as u128) as u64).into(),
        );
        if let Some(a) = &self.ctx.actor {
            f.insert("actor_node".into(), a.node.as_ref().into());
            f.insert("uid".into(), a.uid.into());
            f.insert("gid".into(), a.gid.into());
        }
        if let Some(x) = self.fields.peer_node {
            f.insert("peer_node".into(), x.into());
        }
        if let Some(x) = self.fields.bytes {
            f.insert("bytes".into(), x.into());
        }
        if let Some(x) = self.fields.entry_count {
            f.insert("entry_count".into(), x.into());
        }
        if let Some(x) = self.fields.xattr_count {
            f.insert("xattr_count".into(), x.into());
        }
        if let Some(x) = self.fields.errno {
            f.insert("errno".into(), x.into());
        }
        if let Some(x) = self.fields.grpc_code {
            f.insert(
                "grpc_code".into(),
                format!("{x:?}").to_ascii_lowercase().into(),
            );
        }
        self.ctx.subject_fields(&mut event);
        if let Some(x) = self.fields.path {
            event.fields.insert("path".into(), x.into());
        }
        if let Some(x) = self.fields.guid {
            event.fields.insert("guid".into(), x.into());
        }
        event
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Completion(Instant);
impl Completion {
    pub fn start() -> Option<Self> {
        global()
            .filter(|l| l.enabled(Severity::Info))
            .map(|_| Self(Instant::now()))
    }
    pub fn finish(
        &self,
        ctx: &OperationContext,
        stage: &'static str,
        op: &'static str,
        node: &str,
        result: &'static str,
        fill: impl FnOnce(&mut CompletionFields),
    ) {
        let elapsed = self.0.elapsed();
        let end = SystemTime::now();
        let mut fields = CompletionFields::default();
        fill(&mut fields);
        let mut ctx = ctx.clone();
        // Child calls don't inherit the *filesystem* target: a call might be
        // listing a parent directory or a different contributor.
        if stage == "rpc_client" {
            ctx.subject = None;
        }
        let record = Completed {
            ctx,
            end,
            elapsed,
            stage,
            operation: op,
            result,
            node: node.into(),
            fields,
        };
        let Some(logger) = global() else {
            return;
        };
        if !record.fits()
            || logger
                .tx
                .try_send(Command::Record(Record::Completed(record)))
                .is_err()
        {
            logger.counters.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}
