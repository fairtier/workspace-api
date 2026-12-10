# Temporary keys for Cloudflare R2, without an API token

An Iceberg catalog can give each client a temporary storage key that opens one
table and expires. On AWS and MinIO it gets these from STS. Cloudflare R2 has no
STS. Lakekeeper can ask Cloudflare's API instead, and needs an API token with
admin rights on R2 for that.

`workspace-api` can take the place of STS. It signs the temporary keys itself,
from an S3 key pair that opens only the workspace's bucket. No API token, and no
request to Cloudflare. Clients notice no difference.

**Status: experimental and off by default.** Cloudflare documents
[keys signed this way](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/).
We have not yet used one against R2 itself.

## Turning it on

1. Make an R2 API token with *Object Read & Write* for the one bucket, and set its
   S3 key pair as `WORKSPACE_S3_*`.
2. Set `R2_STS_ENABLED=true`. `workspace-api` then refuses to start if the
   endpoint is not an R2 endpoint or the bucket or the key pair is missing. If the
   bucket holds warehouses with a key prefix, list the prefixes in
   `R2_STS_KEY_PREFIXES`.
3. Give the Lakekeeper warehouse the **same** key pair and the address of the
   **internal** port:

   ```json
   {
     "storage-profile": {
       "type": "s3", "flavor": "s3-compat", "bucket": "...", "region": "auto",
       "endpoint": "https://<account id>.r2.cloudflarestorage.com",
       "sts-enabled": true, "sts-endpoint": "http://workspace-api:8081/r2-sts"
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

## Who gets a key, and what it opens

- **The caller proves that it holds the key pair.** It signs the request with it
  (AWS Signature Version 4), and the signer checks that, with its own hash of the
  body and a clock difference of at most five minutes. Being able to reach the
  port is not enough. Whoever has the pair can already open the bucket, so the
  answer gives nobody more than they had.
- **One table location.** The bucket must be the workspace's. The location must be
  below a warehouse's prefix and never in `uploads/`, `backups/` or one of the
  `_dlt_*` directories that dlt keeps next to its tables. So a dataset called
  `uploads` or `backups` gets no temporary keys: choose another name.
- **Only policies known completely.** The signer compares the session policy with
  the ones Lakekeeper 0.12 and 0.15 send and refuses any difference: another
  statement, a missing condition, a wildcard, an unknown action. A later
  Lakekeeper may change its policy. Then it gets no keys until this package knows
  the new one, so try a new Lakekeeper version with it first.
- **Only the actions asked for.** Reading stays reading, and writing does not
  include deleting. Two things the policy would allow are left out: copying an
  object, and asking whether the bucket exists (`HeadBucket`).
- **15 minutes to one hour.** Anything else is refused. A temporary key cannot be
  taken back alone; revoking the R2 token ends all of them.
- **Nothing secret is logged.** A refusal logs its reason, not the request.

A request that somebody records inside the cluster can be repeated for five
minutes. Use TLS between the two if you do not trust that network: the answer
holds a key and is as readable as the request.
