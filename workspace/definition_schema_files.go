package workspace

import (
	"context"
	"crypto/sha1" //nolint:gosec // git's blob id, not a security check
	"encoding/hex"
	"fmt"
	"strconv"
)

// convergeDefinitionSchema keeps kind's published schema at
// definitionSchemaPath in repo, where the yaml-language-server line of every
// rendered file points: an editor working on a clone checks the file against
// the schema of the workspace-api release that will read it, with nothing to
// fetch. tree is the converge's own read of repo. The file is the
// workspace's: an edit to it is overwritten, as it would be ignored.
func convergeDefinitionSchema(ctx context.Context, client RepoFileClient, repo string, tree []RepoFileEntry, kind DefinitionKind) error {
	doc, err := DefinitionSchemaJSON(kind)
	if err != nil {
		return err
	}
	want := string(doc)
	filePath := definitionSchemaPath(kind)
	sha := ""
	for _, e := range tree {
		if e.Path == filePath {
			sha = e.SHA
			break
		}
	}
	if sha == gitBlobSHA(want) {
		return nil
	}
	if sha != "" {
		// A tree that names the blob by another hash (Gitea in SHA-256
		// mode): compare the content before writing.
		got, current, err := client.GetContents(ctx, repo, filePath)
		if err != nil {
			return fmt.Errorf("read %s: %w", filePath, err)
		}
		if got == want {
			return nil
		}
		sha = current
	}
	if _, err := client.PutContents(ctx, repo, filePath, want, sha, "Update the "+string(kind)+" file schema", nil); err != nil {
		return fmt.Errorf("write %s: %w", filePath, err)
	}
	return nil
}

// gitBlobSHA is git's (SHA-1) object id of a blob holding content.
func gitBlobSHA(content string) string {
	h := sha1.New() //nolint:gosec // see the import
	h.Write([]byte("blob " + strconv.Itoa(len(content)) + "\x00" + content))
	return hex.EncodeToString(h.Sum(nil))
}
