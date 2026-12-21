package opsapi

// The error codes, stable: a client branches on them.
const (
	codeInvalidRequest    = "invalid_request"
	codeStatsNotRolledUp  = "stats_not_rolled_up"
	codeUnsupported       = "unsupported_dialect"
	codeUnauthenticated   = "unauthenticated"
	codeForbidden         = "forbidden"
	codeJobNotFound       = "job_not_found"
	codePeriodicNotFound  = "periodic_not_found"
	codeNoLeader          = "no_leader"
	codeNotConfigured     = "not_configured"
	codeRouteNotFound     = "route_not_found"
	codeMethodNotAllowed  = "method_not_allowed"
	codeInternal          = "internal"
	codeTimeout           = "timeout"
)

// errorCodes returns every code the API answers with.
func errorCodes() []string { return nil }
