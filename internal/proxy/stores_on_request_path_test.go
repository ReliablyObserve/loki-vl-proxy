package proxy

import (
	"context"
	"testing"
)

// With Config.StoresOnRequestPath the store has run when storeOffRequestPath returns, whatever slots are free.
func TestStoresOnRequestPath(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", LogLevel: "error", StoresOnRequestPath: true,
		BackendFeatureProbesDisabled: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	ran := false
	p.storeOffRequestPath(func() { ran = true })
	if !ran {
		t.Fatal("the store runs beside the request")
	}
}
