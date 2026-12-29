package main

// timeoutSections is what testdata/timeout.jsonl.gz must add: the testing package of Go 1.27 wrote these lines, and
// the events gave them to TestTwo/sub and TestHangs/case, which have no fail event.
const timeoutSections = `=== test timeout in example.com/repro/parallel
panic: test timed out after 2s
	running tests:
		TestOne (2s)
		TestTwo/sub (2s)
=== test timeout in example.com/repro/single
panic: test timed out after 2s
	running tests:
		TestHangs (2s)
		TestHangs/case (2s)
`
