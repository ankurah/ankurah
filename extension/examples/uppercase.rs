//! The same typed handler compiles as native Rust and as a Wasm guest.
use ankurah_derive::Component;
use ankurah_extensions::{
    guest::{Request, Step},
    wire, Result as ExtensionResult,
};
use ankurah_stream::SigningKey;

#[derive(Debug, Component)]
#[component(stream_path = "::ankurah_stream", no_ffi, mint = "../mints/format-input.evpack")]
pub struct FormatInput {
    pub text: String,
}

#[derive(Debug, Component)]
#[component(stream_path = "::ankurah_stream", no_ffi, mint = "../mints/format-output.evpack")]
pub struct FormatOutput {
    pub formatted: String,
}

pub fn handle(request: Request<'_>) -> ExtensionResult<Step> {
    if request.resume.is_some() {
        return Ok(Step::Return(request.input.to_vec()));
    }
    let text = wire::decode(request.input)?.entry_point()?.cast::<FormatInput>()?.text()?;
    if request.config == b"delegate" {
        return Ok(Step::Call { slot: 1, input: request.input.to_vec(), state: Vec::new() });
    }
    let formatted = if request.config == b"lower" { text.to_lowercase() } else { text.to_uppercase() };
    // Fixture codec key. Never used as a publisher identity or a grant.
    Ok(Step::Return(wire::encode(&SigningKey::from_bytes(&[1; 32]), (FormatOutput { formatted },))?))
}
ankurah_extensions::export_guest!(super::handle);
