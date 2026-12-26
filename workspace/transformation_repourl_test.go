package workspace

import (
	"errors"
	"testing"
)

// The worker clones repo_url with the transformation's git credentials, so a
// connected repository is https only: no file:// or ssh to the worker's own
// files, no git option smuggled in as a URL, no plaintext http for a token.
// Empty is the workspace's own transformations repository, which the worker
// reaches in-cluster by its own configuration.
func TestValidateRepoURL(t *testing.T) {
	for _, ok := range []string{
		"",
		"https://github.com/acme/dbt.git",
		"https://gitlab.example.com/group/project",
		"HTTPS://github.com/acme/dbt.git",
	} {
		if err := validateRepoURL(ok); err != nil {
			t.Errorf("validateRepoURL(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{
		"http://github.com/acme/dbt.git",
		"file:///var/run/secrets",
		"/srv/repo",
		"ssh://git@github.com/acme/dbt.git",
		"git@github.com:acme/dbt.git",
		"--upload-pack=touch /tmp/x",
		"ext::sh -c touch% /tmp/x",
		"https://",
		"https:///path",
	} {
		var invalid *ErrInvalidTransformation
		if err := validateRepoURL(bad); !errors.As(err, &invalid) || invalid.Field != "repo_url" {
			t.Errorf("validateRepoURL(%q) = %v, want ErrInvalidTransformation on repo_url", bad, err)
		}
	}
}

func TestCheckKeptGitCredentials(t *testing.T) {
	existing := &Transformation{
		RepoURL:        "https://github.com/acme/dbt.git",
		GitCredentials: []byte(`{"username":"x","token":"t"}`),
	}
	for _, ok := range []string{
		"https://github.com/acme/dbt.git",
		"https://github.com/acme/other.git",
		"HTTPS://GitHub.com:443/acme/dbt",
		"", // the workspace's own repository, cloned with its own credentials
	} {
		if err := checkKeptGitCredentials(existing, ok); err != nil {
			t.Errorf("checkKeptGitCredentials(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{
		"https://attacker.example.net/x.git",
		"https://github.com:8443/acme/dbt.git",
	} {
		var invalid *ErrInvalidTransformation
		if err := checkKeptGitCredentials(existing, bad); !errors.As(err, &invalid) {
			t.Errorf("checkKeptGitCredentials(%q) = %v, want ErrInvalidTransformation", bad, err)
		}
	}
	if err := checkKeptGitCredentials(&Transformation{RepoURL: "https://a.example.com/x"}, "https://b.example.com/y"); err != nil {
		t.Errorf("no stored credentials: %v", err)
	}
}

// clear_git_credentials drops the stored credentials, also on a move to
// another host; it is not given with new ones.
func TestKeepGitCredentials_Clear(t *testing.T) {
	existing := &Transformation{RepoURL: "https://git.example.com/a", GitCredentials: []byte(`{"username":"x","token":"t"}`)}
	tr := &Transformation{RepoURL: "https://other.example.com/b", ClearGitCredentials: true}
	if err := keepGitCredentials(existing, tr); err != nil || tr.GitCredentials != nil {
		t.Fatalf("clear: %v, creds %s", err, tr.GitCredentials)
	}
	tr = &Transformation{RepoURL: existing.RepoURL, ClearGitCredentials: true, GitCredentials: []byte(`{"token":"n"}`)}
	var invalid *ErrInvalidSourceCredentials
	if err := keepGitCredentials(existing, tr); !errors.As(err, &invalid) || invalid.Field != "clear_git_credentials" {
		t.Fatalf("clear with new ones: err = %v", err)
	}
	tr = &Transformation{RepoURL: existing.RepoURL}
	if err := keepGitCredentials(existing, tr); err != nil || string(tr.GitCredentials) != string(existing.GitCredentials) {
		t.Fatalf("keep: %v, creds %s", err, tr.GitCredentials)
	}
}
