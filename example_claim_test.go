package tick_test

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestStoreRejectsLateClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &claims{expires: make(map[string]time.Time)}
		expires := time.Now().Add(time.Second)
		won, err := store.Claim(t.Context(), "job@t", expires)
		if err != nil || !won {
			t.Fatalf("first claim = %t, %v", won, err)
		}
		// A second writer reaches the store after the first claim can be
		// forgotten. It must still never win the same occurrence.
		time.Sleep(time.Second)
		won, err = store.Claim(t.Context(), "job@t", expires)
		if err == nil || won {
			t.Fatalf("claim at expiry = %t, %v, want an error", won, err)
		}
	})
}
