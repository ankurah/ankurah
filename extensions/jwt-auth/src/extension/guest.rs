//! The portable evaluator. All operations here also run in the Wasm guest.
use super::{messages::*, protocol::*};
use crate::{
    bound_policy::{BoundPolicy, ReadOperation},
    graph::PolicyGraph,
};
use ankurah_extension_sdk::tasks::{ExtensionContext, GuestTask};
use ankurah_extensions::{Error, Result as ExtResult};

ankurah_extension_sdk::guest_interface! {
    Guest implements JwtPolicy as JwtAgentInstance;
    async (task) {
        Start(StartRequest) -> Ready => start;
        Preflight(PreflightRequest) -> Ready => preflight;
        Authenticate(AuthenticateRequest) -> Decision => authenticate;
    }
    sync {
        Compile(CompileRequest) -> Compiled => compile;
        CanAccess(AccessRequest) -> Decision => access;
        ReadPredicate(ReadRequest) -> ReadFilter => read;
        CheckWrite(WriteRequest) -> Decision => write;
        RegisterSchema(SchemaRequest) -> Decision => register;
    }
}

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

#[derive(Default)]
pub(super) struct Guest {
    task: GuestTask,
    // Each instance is bound to exactly one immutable policy generation.
    policy: Option<BoundPolicy>,
}

impl Guest {
    fn compile(&mut self, input: CompileRequest, _: &[u8]) -> ExtResult<Compiled> {
        let graph = unpack(&input.records)?;
        // Incomplete graph data can be retried after the next live update.
        // A broken protocol or execution failure is a separate host error.
        let plan = BoundPolicy::from_graph(&graph, unpack(&input.protected_models)?).ok();
        Ok(Compiled { rules: pack(&plan)? })
    }
    fn policy(&mut self, config: &[u8]) -> ExtResult<&BoundPolicy> {
        if self.policy.is_none() {
            self.policy = Some(unpack(config)?)
        }
        self.policy.as_ref().ok_or(Error::Missing)
    }
    fn register(&mut self, request: SchemaRequest, _: &[u8]) -> ExtResult<Decision> { Decision::from_result(request.check()) }
    fn access(&mut self, args: AccessRequest, config: &[u8]) -> ExtResult<Decision> {
        let contexts = Principal::contexts(&args.principals)?;
        Decision::from_result(self.policy(config)?.can_access_model(&contexts, &unpack(&args.model)?))
    }
    fn read(&mut self, args: ReadRequest, config: &[u8]) -> ExtResult<ReadFilter> {
        let contexts = Principal::contexts(&args.principals)?;
        let operation = if args.retrieve { ReadOperation::Retrieve } else { ReadOperation::Query };
        Ok(ReadFilter { predicate: pack(&self.policy(config)?.read_predicate(&contexts, operation))? })
    }
    fn write(&mut self, args: WriteRequest, config: &[u8]) -> ExtResult<Decision> {
        let actor = Principal::context(unpack(&args.principal)?);
        let before = args.before.as_deref().map(unpack::<Image>).transpose()?;
        let after = unpack::<Image>(&args.after)?;
        Decision::from_result(self.policy(config)?.check_write(&actor, before.as_ref(), &after))
    }
}

#[cfg(all(feature = "extension-guest", target_arch = "wasm32"))]
use ankurah_extensions::guest::{Request, Step};
#[cfg(all(feature = "extension-guest", target_arch = "wasm32"))]
fn handle(request: Request<'_>) -> ExtResult<Step> {
    std::thread_local! {static INSTANCE:std::cell::RefCell<Guest>=std::cell::RefCell::new(Guest::default());}
    INSTANCE.with_borrow_mut(|guest| guest.step(request))
}
#[cfg(all(feature = "extension-guest", target_arch = "wasm32"))]
ankurah_extensions::export_guest!(super::handle);
