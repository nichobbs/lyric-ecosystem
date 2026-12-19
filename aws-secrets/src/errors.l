//! AwsSecrets.Errors - the `SecretsError` union and its message text.
//!
//! Lives below both `AwsSecrets` and `AwsSecrets.Fetch` so neither imports the
//! other; `AwsSecrets` re-exports it with `pub use`, so callers keep writing
//! `AwsSecrets.SecretsError` and `AwsSecrets.errorMessage`.
@runtime_checked
package AwsSecrets.Errors

import Std.Core

// ─── SecretsError ─────────────────────────────────────────────────────────────
/// Typed error union for Secrets Manager and Parameter Store failures.
@stable(since = "0.1")
pub union SecretsError {
  /// The secret or parameter does not exist or is not accessible with the
  /// current IAM role.
  case NotFound(name: String)
  /// The IAM role does not have permission to retrieve the secret or parameter.
  case AccessDenied(name: String, message: String)
  /// Decryption of a SecureString parameter or KMS-encrypted secret failed.
  case DecryptionError(name: String, message: String)
  /// The secret value is a JSON object but the requested key is absent or
  /// the value is not valid JSON.
  case ParseError(name: String, key: String, message: String)
  /// A transient network or service error.  Retrying after a brief delay
  /// may succeed.
  case NetworkError(name: String, message: String)
  /// The secret is stored as raw binary (Secrets Manager's SecretBinary)
  /// rather than a UTF-8 string (SecretString). This API only supports
  /// string-valued secrets — retrying will never succeed for a binary
  /// secret, unlike NetworkError.
  case BinaryValueUnsupported(name: String)
  /// A configuration value (for example SecretCache.ttlSeconds, read from
  /// its env var) is outside its allowed range.  Nothing was fetched.
  case InvalidConfig(field: String, message: String)
}

/// Human-readable message for logging.
@stable(since = "0.1")
pub func errorMessage(err: in SecretsError): String {
  match err {
    case NotFound(name) -> "Secret not found: " + name
    case AccessDenied(name, msg) -> "Access denied for " + name + ": " + msg
    case DecryptionError(name, msg) -> "Decryption failed for " + name + ": " + msg
    case ParseError(name, key, msg) -> "Parse error for " + name + "[" + key + "]: " + msg
    case NetworkError(name, msg) -> "Network error fetching " + name + ": " + msg
    case BinaryValueUnsupported(name) -> "Secret '" + name +
      "' is stored as binary (SecretBinary), not a string; this API only supports string-valued secrets"
    case InvalidConfig(field, msg) -> "Invalid configuration " + field + ": " + msg
  }
}
