//! Lambda — AWS Lambda runtime adapter for Lyric.
//! Stability: @experimental — the live AWS Lambda runtime has not been
//! exercised in CI.  HTTP entry points (API Gateway v1/v2, ALB) and response
//! streaming are not part of this library: see README "Withdrawn surface".
//!
//! Provides the core vocabulary for writing Lambda functions in Lyric and
//! the serve() entry point that drives the Lambda invocation loop.
//!
//! One composition mode:
//!
//!   Custom event source handlers
//!      Register handlers as typed values with `Lambda.Direct.sqsHandler` /
//!      `rawHandler` / the authorizer handlers, then attach them with
//!      `Lambda.withDirect`.  Dispatch is by static value, not name-based
//!      DLL reflection: the reflective `on*` model was rejected (D099) —
//!      bare function references and cross-package closures are unreliable
//!      (#5362/#5363), so handlers are single-method interfaces the
//!      dispatcher invokes directly.  (The signatures below still apply;
//!      only the registration mechanism changed.)
//!
//!      Handler signatures:
//!        SQS:         func h(event: Lambda.Events.SqsEvent,         ctx: Lambda.LambdaContext): Result[R, Lambda.LambdaError]
//!        SNS:         func h(event: Lambda.Events.SnsEvent,         ctx: Lambda.LambdaContext): Result[Unit, Lambda.LambdaError]
//!        S3:          func h(event: Lambda.Events.S3Event,          ctx: Lambda.LambdaContext): Result[Unit, Lambda.LambdaError]
//!        EventBridge: func h(event: Lambda.Events.EventBridgeEvent, ctx: Lambda.LambdaContext): Result[Unit, Lambda.LambdaError]
//!        DynamoDB:    func h(event: Lambda.Events.DynamoDbEvent,    ctx: Lambda.LambdaContext): Result[Unit, Lambda.LambdaError]
//!        Raw:         func h(payload: String,                       ctx: Lambda.LambdaContext): Result[Unit, Lambda.LambdaError]
//!
//!      where R for SQS may be Unit or Lambda.Events.SqsBatchResponse for
//!      partial-batch-failure reporting.
//!
//! Runtime env vars:
//!   AWS_LAMBDA_RUNTIME_API                  — injected by Lambda; drives the custom runtime loop
//!   LYRIC_CONFIG_LAMBDA_RUNTIME_LOCALPORT   — local test server port (feature="local"; default: 9000)
//!
//! See docs/35-lambda-library.md, decision log D062.
@runtime_checked
@io
package Lambda

pub use Lambda.Types
import Std.Core
import Lambda.Kernel.Runtime as LambdaRuntime
import Lambda.Types
import Lambda.Events
import Lambda.Authorizer

// ─── Runtime config ───────────────────────────────────────────────────────────
/// Runtime configuration read once at startup.
/// In production (feature="aws") localPort is unused.
/// In local mode (feature="local") localPort is the port for the test server.
config Runtime {
  localPort: Int = 9000
}

// ─── Entry point ──────────────────────────────────────────────────────────────
/// Start the Lambda invocation loop.
///
/// In production (feature="aws"):
///   Polls the Lambda Runtime API for events indefinitely.
///   Dispatches each event to the matching registered handler.
///   Posts the response or error back to the runtime API.
///   Blocks until the Lambda execution environment terminates the process.
///
/// In local mode (feature="local"):
///   Listens at localhost:Runtime.localPort for
///   POST /2015-03-31/functions/function/invocations requests.
///   Body: raw Lambda event JSON (identical to the Lambda console test-event format).
///   Response: the Lambda response JSON.
///   Compatible with `aws lambda invoke` and `sam local invoke`.
@stable(since = "0.1")
@cfg(feature = "aws")
pub func serve(app: in LambdaApp): Unit {
  LambdaRuntime.serve(app, Runtime.localPort)
}

@stable(since = "0.1")
@cfg(feature = "local")
pub func serve(app: in LambdaApp): Unit {
  LambdaRuntime.serve(app, Runtime.localPort)
}

@stable(since = "0.1")
@cfg(feature = "jvm")
pub func serve(app: in LambdaApp): Unit {
  LambdaRuntime.serve(app, Runtime.localPort)
}
