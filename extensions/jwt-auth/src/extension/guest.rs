//! The portable evaluator. All operations here also run in the Wasm guest.
use super::{messages::*, protocol::*};
use crate::{
    bound_policy::{BoundPolicy, ReadOperation},
    graph::PolicyGraph,
};
use ankurah_extensions::{
    guest::{Request, Step},
    task::{ExtensionContext, GuestTask},
    Error, Result as ExtResult,
};

// These functions run exclusively on the guest side of the service boundary.
// The live query itself outlives start. The host sends each snapshot to compile.
async fn start(mut ctx: ExtensionContext, _: StartRequest) -> ExtResult<Ready> { WATCH.call(&mut ctx, &codec(), WatchPolicy {}).await }

async fn preflight(mut ctx: ExtensionContext, input: PreflightRequest) -> ExtResult<Ready> {
    let _: ankurah_core_types::ComponentId = unpack(&input.model)?;
    let rows = FETCH.call(&mut ctx, &codec(), FetchPolicy {}).await?;
    // Tracked reads populate the host's replicas. The live subscription is
    // the only publication path, even if this fetch finishes out of order.
    let _: PolicyGraph = unpack(&rows.records)?;
    Ok(Ready {})
}

async fn authenticate(mut ctx: ExtensionContext, _: AuthenticateRequest) -> ExtResult<Decision> {
    let verified = VERIFY.call(&mut ctx, &codec(), VerifyTokens {}).await?;
    // Match the original agent: all verified principals, including explicitly
    // anonymous ones, may proceed to the separate authorization checks.
    Principal::contexts(&verified.principals)?;
    Decision::from_result(Ok(()))
}

fn compile(input: CompileRequest) -> ExtResult<Compiled> {
    let graph = unpack(&input.records)?;
    let policy = BoundPolicy::from_graph(&graph, unpack(&input.protected_models)?)
        .map_err(|_| Error::Message("JWT policy graph is incomplete or inconsistent"))?;
    Ok(Compiled { rules: pack(&policy)? })
}

#[derive(Default)]
pub(super) struct Guest {
    task: GuestTask,
    // Each instance is bound to exactly one immutable policy generation.
    policy: Option<BoundPolicy>,
}

impl Guest {
    pub(super) fn step(&mut self, request: Request<'_>) -> ExtResult<Step> {
        if request.kind != id::<JwtPolicy>() {
            return Err(Error::Incompatible);
        }
        let verb = request.verb;
        if verb == id::<Start>() {
            return self.task.respond(request, codec(), start);
        }
        if verb == id::<Preflight>() {
            return self.task.respond(request, codec(), preflight);
        }
        if verb == id::<Authenticate>() {
            return self.task.respond(request, codec(), authenticate);
        }
        if request.resume.is_some() {
            return Err(Error::Stale);
        }
        let input = request.input;
        if verb == id::<Compile>() {
            return Ok(Step::Return(send(compile(receive(input)?)?)?));
        }
        if verb == id::<RegisterSchema>() {
            let args = receive::<SchemaRequest>(input)?;
            return Ok(Step::Return(send(Decision::from_result(args.check())?)?));
        }
        if self.policy.is_none() {
            self.policy = Some(unpack(request.config)?)
        }
        let policy = self.policy.as_ref().ok_or(Error::Missing)?;
        let answer = if verb == id::<CanAccess>() {
            let args = receive::<AccessRequest>(input)?;
            let contexts = Principal::contexts(&args.principals)?;
            send(Decision::from_result(policy.can_access_model(&contexts, &unpack(&args.model)?))?)?
        } else if verb == id::<ReadPredicate>() {
            let args = receive::<ReadRequest>(input)?;
            let contexts = Principal::contexts(&args.principals)?;
            let operation = if args.retrieve { ReadOperation::Retrieve } else { ReadOperation::Query };
            send(ReadFilter { predicate: pack(&policy.read_predicate(&contexts, operation))? })?
        } else if verb == id::<CheckWrite>() {
            let args = receive::<WriteRequest>(input)?;
            let actor = Principal::context(unpack(&args.principal)?);
            let before = args.before.as_deref().map(unpack::<Image>).transpose()?;
            let after = unpack::<Image>(&args.after)?;
            send(Decision::from_result(policy.check_write(&actor, before.as_ref(), &after))?)?
        } else {
            return Err(Error::Incompatible);
        };
        Ok(Step::Return(answer))
    }
}

#[cfg(all(feature = "extension-guest", target_arch = "wasm32"))]
fn handle(request: Request<'_>) -> ExtResult<Step> {
    std::thread_local! {static INSTANCE:std::cell::RefCell<Guest>=std::cell::RefCell::new(Guest::default());}
    INSTANCE.with_borrow_mut(|guest| guest.step(request))
}
#[cfg(all(feature = "extension-guest", target_arch = "wasm32"))]
ankurah_extensions::export_guest!(super::handle);
