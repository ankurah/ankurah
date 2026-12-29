//! Provisional identities for the JWT extension and its scoped host calls.
use ankurah::Component;

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/jwt-policy.evpack")]
pub struct JwtPolicy {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/jwt-agent-instance.evpack")]
pub struct JwtAgentInstance {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/start.evpack")]
pub struct Start {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/preflight.evpack")]
pub struct Preflight {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/authenticate.evpack")]
pub struct Authenticate {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/compile.evpack")]
pub struct Compile {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/can-access.evpack")]
pub struct CanAccess {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/read-predicate.evpack")]
pub struct ReadPredicate {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/check-write.evpack")]
pub struct CheckWrite {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/register-schema.evpack")]
pub struct RegisterSchema {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/start-request.evpack")]
pub struct StartRequest {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/preflight-request.evpack")]
pub struct PreflightRequest {
    pub model: Vec<u8>,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/authenticate-request.evpack")]
pub struct AuthenticateRequest {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/compile-request.evpack")]
pub struct CompileRequest {
    pub records: Vec<u8>,
    pub protected_models: Vec<u8>,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/compiled.evpack")]
pub struct Compiled {
    pub rules: Vec<u8>,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/access-request.evpack")]
pub struct AccessRequest {
    pub principals: Vec<u8>,
    pub model: Vec<u8>,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/read-request.evpack")]
pub struct ReadRequest {
    pub principals: Vec<u8>,
    pub retrieve: bool,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/read-filter.evpack")]
pub struct ReadFilter {
    pub predicate: Vec<u8>,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/write-request.evpack")]
pub struct WriteRequest {
    pub principal: Vec<u8>,
    pub before: Option<Vec<u8>>,
    pub after: Vec<u8>,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/schema-request.evpack")]
pub struct SchemaRequest {
    pub anonymous: bool,
    pub noop: bool,
    pub protected: bool,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/decision.evpack")]
pub struct Decision {
    pub allowed: bool,
    pub reason: Option<String>,
    pub model: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/ready.evpack")]
pub struct Ready {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/watch-policy.evpack")]
pub struct WatchPolicy {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/fetch-policy.evpack")]
pub struct FetchPolicy {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/verify-tokens.evpack")]
pub struct VerifyTokens {}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/verified-principals.evpack")]
pub struct VerifiedPrincipals {
    pub principals: Vec<u8>,
}

#[derive(Debug, Clone, Component)]
#[component(no_core, no_ffi, mint = "../../mints/policy-rows.evpack")]
pub struct PolicyRows {
    pub records: Vec<u8>,
}
