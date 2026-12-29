//go:build core_test_sources

package presentation

import "testing"

func TestBalanceMeasurementsRejectsMissingTransportAndPolicy(t *testing.T) {
	if _, err := NewBalanceMeasurements(BalanceMeasurementConfig{}); err == nil {
		t.Fatal("accepted missing measurement source and policy")
	}
}
