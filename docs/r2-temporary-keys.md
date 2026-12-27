# Temporary keys for Cloudflare R2, without an API token

An Iceberg catalog can give each client a temporary storage key that opens one
table and expires. On AWS and MinIO it gets these from STS. Cloudflare R2 has no
STS. Lakekeeper can ask Cloudflare's API instead, and needs an API token with
admin rights on R2 for that.

`r2_sts`, a small program in the `workspace-api` image, can take the place of STS.
It signs the temporary keys itself, from an S3 key pair that opens only the
workspace's bucket. No API token, and no request to Cloudflare. Clients notice no
difference.

**Status: off unless you start it.** Cloudflare documents
[keys signed this way](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/).
Against R2 itself, keys with exactly these claims, signed from a pair limited to
one bucket with *Object Read & Write*, were accepted, worked inside their path
(list, read, write in parts, delete) and were refused outside it and for every
action they did not carry. What has not run on R2 yet is the whole chain with
Lakekeeper in front; Lakekeeper checks that itself before it stores the warehouse
(step 3 below), so trying it changes nothing when it fails.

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
   the warehouse stays as it was. From Go, set `STSEndpoint` in `core.S3Config`
   (with delegation `vended`; any other mode is refused). The RPC API cannot set
   or show it: `WarehouseService` has no such field.

When the key pair changes, change it in both places: until both have the same
one, the catalog gets no temporary keys. `UpdateWarehouse` with a
`storage_credential` keeps an R2 warehouse on the signer: it reads the
`sts-endpoint` back from the catalog and hands over the key pair alone, so a
Cloudflare account and token sent with it are dropped, and none is needed.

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
  port is not enough. The same signed request may be sent again within those
  five minutes and gets a fresh key; whoever can see the request on localhost
  can see the answer too. Whoever has the pair can already open the bucket, so the
  answer gives nobody more than they had.
- **One table location.** The bucket must be the workspace's. The location must be
  below a warehouse's prefix, never a whole warehouse, and never in `uploads/`,
  `backups/` or one of the `_dlt_*` directories that dlt keeps next to its tables.
  So a dataset called `uploads` or `backups` gets no temporary keys: choose another
  name.
- **What is below the location is the catalog's business.** The signer checks
  the location it is asked for, not what lies under it: it cannot tell a table's
  directory from a namespace's. Lakekeeper refuses a table whose location
  contains another table, but dlt's `_dlt_*` directories are not tables. So a
  catalog user who may create tables can place one at a dlt dataset's directory
  that holds no table yet (a first load that failed after writing its state, or
  a dataset whose tables were all dropped) and get a key that also opens that
  dataset's `_dlt_*` state.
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
| `sts-session-policy-principal` (Lakekeeper 0.15) | Leave off. It adds `"Principal": "*"` to every statement, and the signer refuses that policy. |
| `allow-object-tagging` (Lakekeeper 0.15.3 and later) | Leave off, the default. R2 has no object tags, and the signer refuses a policy with `s3:GetObjectTagging` or `s3:PutObjectTagging`. |

## Upgrading Lakekeeper

The signer knows the policies of Lakekeeper 0.12.4 and 0.15.1 and refuses any
other. A Lakekeeper that writes its policy differently gets no keys at all, so
every client that reads through the catalog (a query engine, a dashboard, dbt,
somebody's own DuckDB) stops. Lakekeeper's database migrations usually go one
way, so rolling such an upgrade back may not be possible. Test before the new
version reaches a workspace that uses the signer:

1. **Read the change.** Compare the new tag with the one in use, in Lakekeeper's
   S3 storage code (`get_sts_policy_string` and `assume_role_with_sts`, in
   `crates/lakekeeper/src/service/storage/s3.rs` in 0.12 and 0.15): the policy text,
   the actions per operation, the parameters of the request
   (`RoleSessionName`, `DurationSeconds`, `Policy`), how it is signed, and
   whether `sts-endpoint` is still used for an S3-compatible flavour.
2. **No change:** nothing to do here. **A change:** add the new policy byte for
   byte to `r2sts/r2sts_test.go` (next to `policy012` and `policy015`), make
   `knownPolicies` accept it, and keep the old ones until no workspace runs
   them. New actions need a line in `objectActions` with what they are in R2's
   terms, or the policy stays refused. Release this repository, and move the
   signer's image before or together with Lakekeeper's.
3. **On a workspace that uses the signer**, after the upgrade: the signer logs
   no `refused a request for a temporary R2 key`, and a query, a dashboard and an
   outside DuckDB that takes the catalog's keys all read a table.

A refusal logs its reason only, never the policy, so step 1 is the place to
find out what changed.
