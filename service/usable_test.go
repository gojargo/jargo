package service_test

import (
	"context"
	"testing"
)

// New settings may be the ones that make a service work, so a settings update
// that changed something gives a service written off another chance.
func TestSettingsUpdatedGivesTheServiceAnotherChance(t *testing.T) {
	ctx := context.Background()
	svc := newDescriber("Svc")
	svc.SetUsable(ctx, false)

	svc.SettingsUpdated(ctx)

	if !svc.Usable() {
		t.Error("the service is still unusable after its settings changed")
	}
}
