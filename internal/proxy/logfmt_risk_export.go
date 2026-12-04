package proxy

// LogfmtParseRiskQueries is the probe logfmtParseRisk sends (full) and the candidate probe that precedes it, for a
// base query and the labels the plan groups by. The live compatibility tests (test/e2e-compat) send them to the
// VictoriaLogs versions of the matrix and hold their answers to the regexps the probe stands for.
func LogfmtParseRiskQueries(base string, fields []string, stored map[string]string) (full, candidates string) {
	return logfmtParseRiskQueries(base, fields, stored)
}
