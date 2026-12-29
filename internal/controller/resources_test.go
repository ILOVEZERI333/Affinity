package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	infrav1 "github.com/affinity/distriscrape/api/v1"
)

func TestWebhookEnvPrefersSecret(t *testing.T) {
	s := &infrav1.DistributedScraper{Spec: infrav1.DistributedScraperSpec{WebhookDestination: "https://plain.example"}}
	if got := webhookEnv(s); got.Value != "https://plain.example" || got.ValueFrom != nil {
		t.Errorf("without a secret: %+v", got)
	}

	s.Spec.WebhookSecretRef = &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "discord"},
		Key:                  "url",
	}
	got := webhookEnv(s)
	if got.Value != "" || got.ValueFrom == nil || got.ValueFrom.SecretKeyRef.Name != "discord" || got.ValueFrom.SecretKeyRef.Key != "url" {
		t.Errorf("with a secret: %+v", got)
	}
}
