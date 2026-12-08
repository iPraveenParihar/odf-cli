# Fast-diff features

ceph-csi uses RBD DiffIterate for block usage metrics and changed-block
tracking. This needs the RBD image features `exclusive-lock`, `object-map` and
`fast-diff`. Older PVC images (for example those created before ODF 4.11, when
the default StorageClass enabled only `layering`) lack them.

The `fast-diff` command finds those images and enables the features,
then rebuilds the object-map. It only touches an image that is **not mounted,
attached or mapped anywhere**, so scale the workload down first.

Supported: a single cluster (internal and external mode). In provider/client
(hosted) mode `enable` refuses to run, because pods and volume attachments live
on the client clusters.

The command supports the following sub commands:

* [ls](#ls)
* [enable](#enable)

## ls

Lists RBD PVCs whose image is missing any of the three features, with the
missing features and whether the image is in use.

* `--pool <pool>`: only images in this pool
* `--rados-namespace <ns>`: only images in this RADOS namespace
* `--pvc-namespace <ns>`: only PVCs in this Kubernetes namespace
* `-o, --output table|json`: output format (default `table`)

```bash
odf fast-diff ls

# NAMESPACE  PVC      POOL                    IMAGE            MISSING                              IN-USE
# app1       db-data  ocs-storagecluster-cbp  csi-vol-6f1c...  exclusive-lock,object-map,fast-diff  yes (attached to node node-2)
# app2       logs     ocs-storagecluster-cbp  csi-vol-91aa...  exclusive-lock,object-map,fast-diff  no
```

## enable

`enable <pvc-namespace>/<pvc> [...] | --all` enables the missing features on the
images of the given PVCs (or every RBD PVC with `--all`).

* `--dry-run`: run the checks and print what would be done without changing anything
* `--all`: process every RBD PVC (cannot be combined with explicit PVCs)

An image is skipped, with the reason printed, unless all of these hold:

1. no Pod (other than `Succeeded` or `Failed`) uses the PVC;
2. no VolumeAttachment exists for the PV;
3. `rbd status` shows no watchers (this catches krbd and rbd-nbd mappings);
4. the image is not a mirrored secondary.

Checks 1-3 are repeated right before every change to the image.

Per image, `enable` then:

1. enables the missing features in the order `exclusive-lock`, `object-map`, `fast-diff`;
2. rebuilds the object-map of HEAD and of every snapshot;
3. verifies that all features are present, no `object map invalid` / `fast diff invalid`
   flag is set and there are still no watchers.

Re-running is safe: every step is driven by the current state of the image. If a
run is interrupted, run `enable` again and it continues where it left off.

```bash
odf fast-diff enable app2/logs

# app2/logs (csi-vol-91aa...): checks passed
#   enabled exclusive-lock
#   enabled object-map
#   enabled fast-diff
#   rebuilt object-map (HEAD + 2 snapshots)
#   verified: features ok, no invalid flags
```

```bash
odf fast-diff enable app2/logs --dry-run

# app2/logs (csi-vol-91aa...): checks passed
#   would enable exclusive-lock
#   would enable object-map
#   would enable fast-diff
#   would rebuild object-map (HEAD + 2 snapshots)
```

## Workflow

1. `odf fast-diff ls`
2. Scale down the workloads that use the listed PVCs.
3. `odf fast-diff enable <pvc-namespace>/<pvc>`
4. Scale the workloads back up.
