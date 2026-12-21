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

// With Config.StoresHeldUntilWait a store runs only in WaitOffRequestPathStores.
func TestStoresHeldUntilWait(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", LogLevel: "error", StoresHeldUntilWait: true,
		BackendFeatureProbesDisabled: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	ran := 0
	p.storeOffRequestPath(func() { ran++ })
	if ran != 0 {
		t.Fatal("a held store ran")
	}
	p.WaitOffRequestPathStores()
	p.WaitOffRequestPathStores()
	if ran != 1 {
		t.Fatalf("the held store ran %d times", ran)
	}
}
