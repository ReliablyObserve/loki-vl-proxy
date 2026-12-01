package proxy

import "testing"

// BenchmarkFieldValueTranslation_NoAlias is the cost of a query that holds no alias: the screen only. It allocates
// nothing.
func BenchmarkFieldValueTranslation_NoAlias(b *testing.B) {
	tr := mustParseTranslation(b, envTranslation)
	query := `sum by (level) (count_over_time({app="api-gateway", env="prod"} |= "error" | json | level="error" [5m]))`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, changed := tr.translate(query, testVLField); changed {
			b.Fatal("changed")
		}
	}
}

// BenchmarkFieldValueTranslation_Translate is the cost of a query with one alias in its selector.
func BenchmarkFieldValueTranslation_Translate(b *testing.B) {
	tr := mustParseTranslation(b, envTranslation)
	query := `sum by (level) (count_over_time({app="api-gateway", env="production"} |= "error" | json | level="error" [5m]))`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, changed := tr.translate(query, testVLField); !changed {
			b.Fatal("not changed")
		}
	}
}

// BenchmarkFieldValueTranslation_Checked is the whole translation of a query with aliases in its selector, its label
// filter and a drop matcher, with the check against the parsed query: two parses, two fingerprints and the scan.
func BenchmarkFieldValueTranslation_Checked(b *testing.B) {
	tr := mustParseTranslation(b, envTranslation)
	query := `sum by (level) (count_over_time({app="api-gateway", env="production"} |= "error" | json | env="staging" | drop env="live" [5m]))`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, outcome := tr.translateChecked(query, testVLField); outcome != fieldValueTranslated {
			b.Fatal(outcome)
		}
	}
}
