# Temporary keys for Cloudflare R2, without an API token

An Iceberg catalog can give each client a temporary storage key that opens one
table and expires. On AWS and MinIO it gets these from STS. Cloudflare R2 has no
STS. Lakekeeper can ask Cloudflare's API instead, and needs an API token with
admin rights on R2 for that.

`r2_sts`, a small program in the `workspace-api` image, can take the place of STS.
It signs the temporary keys itself, from an S3 key pair that opens only the
workspace's bucket. No API token, and no request to Cloudflare. Clients notice no
difference.

**Status: experimental.** Nothing starts it unless you do. Cloudflare documents
[keys signed this way](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/).
We have not yet used one against R2 itself.

## Turning it on

1. Make an R2 API token with *Object Read & Write* for the one bucket. You need its
   S3 key pair.
2. Run `/bin/r2_sts` **in Lakekeeper's pod**, as a
   [sidecar](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/)
   (an init container with `restartPolicy: Always`), so that it starts before
   Lakekeeper and stops after it:

   ```yaml
   initContainers:
     - name: r2-sts
       image: ghcr.io/fairtier/workspace-api:<version>
       command: ["/bin/r2_sts"]
       restartPolicy: Always
       startupProbe: # Lakekeeper waits until keys are served
         exec: { command: ["/bin/r2_sts", "check"] }
         periodSeconds: 1
         failureThreshold: 30
       env: # from a Secret
         - name: R2_STS_S3_ENDPOINT
         - name: R2_STS_S3_BUCKET
         - name: R2_STS_S3_ACCESS_KEY_ID
         - name: R2_STS_S3_SECRET_ACCESS_KEY
   ```

   | Variable | Purpose |
   | --- | --- |
   | `R2_STS_S3_*` | The four above, all required. The endpoint is `https://<account id>.r2.cloudflarestorage.com`. With one missing or wrong it does not start. |
   | `R2_STS_KEY_PREFIXES` | Comma-separated key prefixes of **all** warehouses in the bucket; `/` is one without a prefix. Default `/`. |
   | `R2_STS_PORT` | Default `8085`. |

3. Give the Lakekeeper warehouse the **same** key pair and the address:

   ```json
   {
     "storage-profile": {
       "type": "s3", "flavor": "s3-compat", "bucket": "...", "region": "auto",
       "endpoint": "https://<account id>.r2.cloudflarestorage.com",
       "sts-enabled": true, "sts-endpoint": "http://127.0.0.1:8085/r2-sts"
     },
     "storage-credential": {
       "type": "s3", "credential-type": "access-key",
       "access-key-id": "...", "secret-access-key": "..."
     }
   }
   ```

   Lakekeeper tries the keys on the bucket before it stores this. If it refuses,
   the warehouse stays as it was. From Go, set `STSEndpoint` in `core.S3Config`.

When the key pair changes, change it in both places: until both have the same
one, the catalog gets no temporary keys.

## Why it runs next to the catalog

Without it the catalog cannot hand out a key. In the same pod the two live and die
together, and restarting `workspace-api` does not stop the tables. It listens on
localhost only, so no other pod can reach it and no key crosses the network. The
pod learns nothing new: Lakekeeper has the same key pair. It needs about 8 MB
of memory, 13 MB after a burst of requests.

## Who gets a key, and what it opens

- **The caller proves that it holds the key pair.** It signs the request with it
  (AWS Signature Version 4), and the signer checks that, with its own hash of the
  body and a clock difference of at most five minutes. Being able to reach the
  port is not enough. Whoever has the pair can already open the bucket, so the
  answer gives nobody more than they had.
- **One table location.** The bucket must be the workspace's. The location must be
  below a warehouse's prefix, never a whole warehouse, and never in `uploads/`,
  `backups/` or one of the `_dlt_*` directories that dlt keeps next to its tables.
  So a dataset called `uploads` or `backups` gets no temporary keys: choose another
  name.
- **Only policies known completely.** The signer compares the session policy with
  the ones Lakekeeper 0.12 and 0.15 send and refuses any difference: another
  statement, a missing condition, a wildcard, an unknown action. A later
  Lakekeeper may change its policy. Then it gets no keys until this package knows
  the new one, so try a new Lakekeeper version with it first.
- **Only the actions asked for.** Reading stays reading, and writing does not
  include deleting. Two things the policy would allow are left out: copying an
  object, and asking whether the bucket exists (`HeadBucket`).
- **Nothing secret is logged.** A refusal logs its reason, not the request.

A temporary key cannot be taken back alone; revoking the R2 token ends all of them.

## What is not served

These settings of a Lakekeeper warehouse make every request fail, because R2 has
nothing like them and a key that ignores them would mislead:

| Setting | |
| --- | --- |
| `sts-role-arn`, `assume-role-arn` | Leave out. `core.S3Config` refuses the role together with `STSEndpoint`. |
| `sts-session-tags` | Leave empty. |
| `external-id` of the credential | Leave out. |
| `aws-kms-key-arn` | Leave out. |
| `sts-token-validity-seconds` | 900 to 3600. The default, 3600, is fine. |
