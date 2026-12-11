package s3store

import (
	"path/filepath"
	"testing"
)

func TestDefaultClientUsesSDKCredentialChain(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_DEFAULT_PROFILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "example-id")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "example-secret")
	t.Setenv("AWS_SESSION_TOKEN", "example-session")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	client, err := NewDefaultClient(t.Context(), Config{Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := client.Options()
	creds, err := cfg.Credentials.Retrieve(t.Context())
	if err != nil || creds.AccessKeyID != "example-id" || creds.SecretAccessKey != "example-secret" ||
		creds.SessionToken != "example-session" || cfg.Region != "us-east-1" {
		t.Fatalf("SDK did not resolve environment credentials in the configured region: %v", err)
	}
}
