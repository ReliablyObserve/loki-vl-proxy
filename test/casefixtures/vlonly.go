package casefixtures

// VictoriaLogsOnlyServices are the services the e2e stack's own seed (test/e2e-compat/testdata.go) writes to
// VictoriaLogs and never to Loki: the streams marked VLOnly whose service no other stream of the seed carries. An
// endpoint that lists services can only differ from Loki's by them. TestVictoriaLogsOnlyServicesAreTheSeeds holds the
// list to the seed.
var VictoriaLogsOnlyServices = []string{"otel-api-service", "otel-auth-service", "otel-frontend", "otel-worker"}
