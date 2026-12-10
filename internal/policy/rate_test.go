package policy

import "testing"

func TestRateBudgetValidation(t *testing.T) {
	cfg := Default()
	cfg.Tenants = map[string]Tenant{"a": {
		Limits:          cfg.DefaultTenant.Limits,
		RateBytesPerSec: 4 * MiB,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid rate rejected: %v", err)
	}

	for _, rate := range []int64{1, KiB, MaxRate + 1, -1} {
		bad := Default()
		bad.Tenants = map[string]Tenant{"a": {
			Limits:          bad.DefaultTenant.Limits,
			RateBytesPerSec: rate,
		}}
		if err := bad.Validate(); err == nil {
			t.Fatalf("accepted out-of-range rate %d", rate)
		}
	}

	// Zero means unthrottled and stays valid, including on the default tenant.
	zero := Default()
	zero.DefaultTenant.RateBytesPerSec = 0
	if err := zero.Validate(); err != nil {
		t.Fatalf("zero rate should mean unlimited: %v", err)
	}
}

func TestRateRoundTripsThroughConfig(t *testing.T) {
	cfg := Default()
	cfg.DefaultTenant.RateBytesPerSec = 8 * MiB
	cfg.Tenants = map[string]Tenant{"fast": {
		Limits:          cfg.DefaultTenant.Limits,
		RateBytesPerSec: 12 * MiB,
	}}
	m, err := New(cfg, 4)
	if err != nil {
		t.Fatal(err)
	}
	got := m.Current().Config
	if got.DefaultTenant.RateBytesPerSec != 8*MiB {
		t.Fatalf("default rate lost: %d", got.DefaultTenant.RateBytesPerSec)
	}
	if got.ForTenant("fast").RateBytesPerSec != 12*MiB {
		t.Fatalf("override rate lost: %d", got.ForTenant("fast").RateBytesPerSec)
	}
	if got.ForTenant("other").RateBytesPerSec != 8*MiB {
		t.Fatalf("fallback rate wrong: %d", got.ForTenant("other").RateBytesPerSec)
	}
}
