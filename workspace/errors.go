package workspace

import "errors"

// Workspace-plane error sentinels. Names and messages are unchanged from
// their previous domain-package homes so Connect error mapping and Console
// behavior stay byte-identical across the plane split.
var (
	// ErrWorkspaceNotFound means the requested slug does not address a
	// workspace this deployment serves. Centrally the Resolver returns the
	// control plane's not-found instead; this sentinel exists for box-local
	// resolvers (StaticResolver), which know exactly one workspace.
	ErrWorkspaceNotFound = errors.New("workspace not found")

	ErrCustomerNotProvisioned = errors.New("customer not provisioned")
	ErrInvalidRole            = errors.New("invalid role: must be reader, writer, or admin")
	ErrInvalidWarehouseName   = errors.New("invalid warehouse name: must be lowercase alphanumeric with hyphens, 1-63 characters")
	ErrInvalidKeyPrefix       = errors.New("invalid key prefix: must be lowercase alphanumeric with hyphens, 1-63 characters")
	ErrInvalidS3Endpoint      = errors.New("invalid S3 endpoint: must be an http(s) URL with a public host")
	ErrWarehouseNotFound      = errors.New("warehouse not found")
	ErrWarehouseAlreadyExists = errors.New("a warehouse with this name already exists")
	// ErrWarehouseIsDefault refuses deleting the workspace's own warehouse,
	// which pipelines and transformations write to.
	ErrWarehouseIsDefault = errors.New("this is the workspace's own warehouse, which pipelines and transformations write to; it cannot be deleted")
	// ErrWarehouseNotEmpty refuses deleting a warehouse that still has
	// namespaces: a delete never takes tables with it.
	ErrWarehouseNotEmpty = errors.New("the warehouse still has namespaces; drop them first")
	// ErrInvalidStorageCredential refuses a storage credential without its
	// key pair.
	ErrInvalidStorageCredential = errors.New("a storage credential needs access_key_id and secret_access_key")
	// ErrInvalidR2Credential refuses rotating an R2 warehouse's vended
	// credential without the Cloudflare account and token.
	ErrInvalidR2Credential = errors.New("this R2 warehouse vends credentials: the storage credential needs cloudflare_account_id and cloudflare_api_token too")

	ErrPipelineNotFound      = errors.New("pipeline not found")
	ErrPipelineAlreadyExists = errors.New("pipeline already exists")
	ErrPipelineRunNotFound   = errors.New("pipeline run not found")
	// ErrRunFinished is a store's answer to a report that would move a
	// finished run (success, failed) of any kind back to pending or running:
	// a late progress report, delivered after the run's final one. Nothing
	// of it is written, and the report service drops it without an error,
	// so the run keeps its outcome and the path that recorded the outcome
	// still finds it to announce (Claim*RunFailure / Claim*RunSuccess).
	ErrRunFinished = errors.New("the run already finished: a report of an earlier state is ignored")
	// ErrPipelineNotArchived refuses to purge a live pipeline: purge removes
	// an archived one for good, and a delete archives first.
	ErrPipelineNotArchived = errors.New("pipeline is not archived; delete it first, then purge it")
	// ErrPurgeNotAdmin refuses a purge to a member who does not administer
	// the workspace: it destroys run history that a delete keeps.
	ErrPurgeNotAdmin               = errors.New("only a workspace administrator can purge an archived pipeline")
	ErrTransformationNotFound      = errors.New("transformation not found")
	ErrTransformationAlreadyExists = errors.New("transformation already exists")
	ErrTransformationRunNotFound   = errors.New("transformation run not found")
	// ErrTransformationDisabled refuses a manual run of a disabled
	// transformation: the worker never runs one (disabled means never — by
	// schedule, chain or trigger), so a queued run would stay pending forever.
	ErrTransformationDisabled = errors.New("transformation is disabled; enable it to run it")
	ErrDraftNotConfigured     = errors.New("AI pipeline drafting is not configured on this server")
	ErrDraftRateLimited       = errors.New("too many drafting requests; please wait and try again")
	ErrOAuthGrantNotFound     = errors.New("oauth grant not found, already used, or expired")

	// ErrOAuthClientNotFound means this customer has not connected an OAuth
	// application for the provider yet. It is a precondition, not a failure:
	// the Console turns it into "connect your Google app first" rather than an
	// error toast.
	ErrOAuthClientNotFound = errors.New("no OAuth client configured for this workspace")

	// ErrInvalidOAuthClient rejects a malformed client pair on save.
	ErrInvalidOAuthClient = errors.New("invalid OAuth client: client id and client secret are both required")

	// ErrUnsupportedOAuthProvider guards the provider column: the store shape is
	// generic, the flow behind it is not.
	ErrUnsupportedOAuthProvider = errors.New("unsupported OAuth provider")
)
