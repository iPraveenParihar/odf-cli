/*
Copyright 2026 Red Hat, Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package fastdiff lists RBD PVC images that lack the exclusive-lock,
// object-map and fast-diff features and enables them when the image is not
// mounted, attached or mapped anywhere.
package fastdiff

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	rbdDriverSuffix = ".rbd.csi.ceph.com"

	flagObjectMapInvalid = "object map invalid"
	flagFastDiffInvalid  = "fast diff invalid"
)

// RequiredFeatures lists the features in the order they must be enabled; each
// feature depends on the previous one.
var RequiredFeatures = []string{"exclusive-lock", "object-map", "fast-diff"}

// Runner runs an rbd command and returns its stdout.
type Runner interface {
	Rbd(ctx context.Context, args ...string) (string, error)
}

// Manager implements the fast-diff operations.
type Manager struct {
	Kube   kubernetes.Interface
	Runner Runner
	// IsHosted reports whether the cluster is a provider serving hosted
	// (client) clusters. Optional; when nil the cluster is assumed not hosted.
	IsHosted func(ctx context.Context) (bool, error)
	Out      io.Writer
}

// Image is an RBD image backing a PVC.
type Image struct {
	Namespace      string   `json:"namespace"`
	PVC            string   `json:"pvc"`
	PV             string   `json:"pv"`
	Pool           string   `json:"pool"`
	RadosNamespace string   `json:"radosNamespace,omitempty"`
	Name           string   `json:"image"`
	Missing        []string `json:"missing"`
	InUse          bool     `json:"inUse"`
	InUseBy        string   `json:"inUseBy,omitempty"`
}

// Spec returns the rbd image spec: pool/[namespace/]image.
func (i Image) Spec() string {
	if i.RadosNamespace != "" {
		return fmt.Sprintf("%s/%s/%s", i.Pool, i.RadosNamespace, i.Name)
	}
	return fmt.Sprintf("%s/%s", i.Pool, i.Name)
}

// ListOptions filters the images returned by List.
type ListOptions struct {
	Pool           string
	RadosNamespace string
	PVCNamespace   string
}

type rbdInfo struct {
	Features  []string `json:"features"`
	Flags     []string `json:"flags"`
	Mirroring *struct {
		State   string `json:"state"`
		Primary bool   `json:"primary"`
	} `json:"mirroring"`
}

type rbdStatus struct {
	Watchers []struct {
		Address string `json:"address"`
	} `json:"watchers"`
}

type rbdSnap struct {
	Name      string `json:"name"`
	Namespace *struct {
		Type string `json:"type"`
	} `json:"namespace"`
}

func (info rbdInfo) missing() []string {
	have := map[string]bool{}
	for _, f := range info.Features {
		have[f] = true
	}
	var missing []string
	for _, f := range RequiredFeatures {
		if !have[f] {
			missing = append(missing, f)
		}
	}
	return missing
}

func (info rbdInfo) hasInvalidFlags() bool {
	for _, f := range info.Flags {
		if f == flagObjectMapInvalid || f == flagFastDiffInvalid {
			return true
		}
	}
	return false
}

// isSecondary reports whether the image is a non-primary mirrored image.
func (info rbdInfo) isSecondary() bool {
	return info.Mirroring != nil && info.Mirroring.State == "enabled" && !info.Mirroring.Primary
}

func (m *Manager) rbdJSON(ctx context.Context, out any, args ...string) error {
	args = append(args, "--format", "json")
	stdout, err := m.Runner.Rbd(ctx, args...)
	if err != nil {
		return fmt.Errorf("rbd %s: %w", strings.Join(args, " "), err)
	}
	if err := json.Unmarshal([]byte(stdout), out); err != nil {
		return fmt.Errorf("parse output of rbd %s: %w", strings.Join(args, " "), err)
	}
	return nil
}

func (m *Manager) info(ctx context.Context, img Image) (rbdInfo, error) {
	var info rbdInfo
	err := m.rbdJSON(ctx, &info, "info", img.Spec())
	return info, err
}

func (m *Manager) watchers(ctx context.Context, img Image) (int, error) {
	var st rbdStatus
	if err := m.rbdJSON(ctx, &st, "status", img.Spec()); err != nil {
		return 0, err
	}
	return len(st.Watchers), nil
}

// usage is a snapshot of Kubernetes objects that use PVCs/PVs.
type usage struct {
	podsByPVC map[string]string // ns/pvc -> pod name
	nodeByPV  map[string]string // pv -> node name
}

func (m *Manager) collectUsage(ctx context.Context, namespace string) (*usage, error) {
	u := &usage{podsByPVC: map[string]string{}, nodeByPV: map[string]string{}}

	pods, err := m.Kube.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to list pods: %w", err)
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, vol := range pod.Spec.Volumes {
			if vol.PersistentVolumeClaim != nil {
				u.podsByPVC[pod.Namespace+"/"+vol.PersistentVolumeClaim.ClaimName] = pod.Name
			}
		}
	}

	vas, err := m.Kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to list volumeattachments: %w", err)
	}
	for _, va := range vas.Items {
		if va.Spec.Source.PersistentVolumeName != nil {
			u.nodeByPV[*va.Spec.Source.PersistentVolumeName] = va.Spec.NodeName
		}
	}
	return u, nil
}

// inUseReason returns a non-empty reason when the image is mounted, attached
// or mapped (checks 1-3).
func (m *Manager) inUseReason(ctx context.Context, img Image) (string, error) {
	u, err := m.collectUsage(ctx, img.Namespace)
	if err != nil {
		return "", err
	}
	return m.inUseReasonWith(ctx, u, img)
}

func (m *Manager) inUseReasonWith(ctx context.Context, u *usage, img Image) (string, error) {
	if pod, ok := u.podsByPVC[img.Namespace+"/"+img.PVC]; ok {
		return fmt.Sprintf("mounted by pod %s/%s", img.Namespace, pod), nil
	}
	if node, ok := u.nodeByPV[img.PV]; ok {
		return fmt.Sprintf("attached to node %s", node), nil
	}
	n, err := m.watchers(ctx, img)
	if err != nil {
		return "", err
	}
	if n > 0 {
		return fmt.Sprintf("mapped (%d watchers)", n), nil
	}
	return "", nil
}

// List returns the RBD PVC images that miss at least one required feature.
func (m *Manager) List(ctx context.Context, opts ListOptions) ([]Image, error) {
	candidates, err := m.candidates(ctx, opts)
	if err != nil {
		return nil, err
	}
	u, err := m.collectUsage(ctx, opts.PVCNamespace)
	if err != nil {
		return nil, err
	}

	var images []Image
	for _, img := range candidates {
		info, err := m.info(ctx, img)
		if err != nil {
			return nil, err
		}
		img.Missing = info.missing()
		if len(img.Missing) == 0 {
			continue
		}
		reason, err := m.inUseReasonWith(ctx, u, img)
		if err != nil {
			return nil, err
		}
		img.InUse = reason != ""
		img.InUseBy = reason
		images = append(images, img)
	}
	return images, nil
}

// candidates maps bound RBD PVs to their images.
func (m *Manager) candidates(ctx context.Context, opts ListOptions) ([]Image, error) {
	pvs, err := m.Kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to list persistent volumes: %w", err)
	}
	var images []Image
	for _, pv := range pvs.Items {
		img, ok := imageFromPV(pv)
		if !ok {
			continue
		}
		if opts.PVCNamespace != "" && img.Namespace != opts.PVCNamespace {
			continue
		}
		if opts.Pool != "" && img.Pool != opts.Pool {
			continue
		}
		if opts.RadosNamespace != "" && img.RadosNamespace != opts.RadosNamespace {
			continue
		}
		images = append(images, img)
	}
	sort.Slice(images, func(i, j int) bool {
		a, b := images[i], images[j]
		if a.Namespace != b.Namespace {
			return a.Namespace < b.Namespace
		}
		return a.PVC < b.PVC
	})
	return images, nil
}

func imageFromPV(pv corev1.PersistentVolume) (Image, bool) {
	csi := pv.Spec.CSI
	if csi == nil || !strings.HasSuffix(csi.Driver, rbdDriverSuffix) {
		return Image{}, false
	}
	if pv.Spec.ClaimRef == nil || pv.Status.Phase != corev1.VolumeBound {
		return Image{}, false
	}
	name, pool := csi.VolumeAttributes["imageName"], csi.VolumeAttributes["pool"]
	if name == "" || pool == "" {
		return Image{}, false
	}
	return Image{
		Namespace:      pv.Spec.ClaimRef.Namespace,
		PVC:            pv.Spec.ClaimRef.Name,
		PV:             pv.Name,
		Pool:           pool,
		RadosNamespace: csi.VolumeAttributes["radosNamespace"],
		Name:           name,
	}, true
}

// Result is the outcome of enabling features on one image.
type Result struct {
	Image   Image
	Skipped string // reason, when skipped
	Err     error
}

// EnableOptions controls Enable.
type EnableOptions struct {
	// PVCs are "<namespace>/<name>" entries. Ignored when All is set.
	PVCs   []string
	All    bool
	DryRun bool
}

// Enable enables the missing features on the requested images. Images that
// fail a safety check are skipped with a reason; errors are returned per image.
func (m *Manager) Enable(ctx context.Context, opts EnableOptions) ([]Result, error) {
	if m.IsHosted != nil {
		hosted, err := m.IsHosted(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to detect hosted (provider) mode: %w", err)
		}
		if hosted {
			return nil, fmt.Errorf("enabling the fast-diff features is not supported in provider/client (hosted) mode: " +
				"pods and volume attachments on client clusters cannot be checked")
		}
	}
	if !opts.All && len(opts.PVCs) == 0 {
		return nil, fmt.Errorf("specify at least one <pvc-namespace>/<pvc> or --all")
	}

	targets, err := m.targets(ctx, opts)
	if err != nil {
		return nil, err
	}

	results := make([]Result, 0, len(targets))
	for _, img := range targets {
		res := Result{Image: img}
		res.Skipped, res.Err = m.enableImage(ctx, img, opts.DryRun)
		m.report(res)
		results = append(results, res)
	}
	return results, nil
}

func (m *Manager) targets(ctx context.Context, opts EnableOptions) ([]Image, error) {
	all, err := m.candidates(ctx, ListOptions{})
	if err != nil {
		return nil, err
	}
	if opts.All {
		return all, nil
	}
	byPVC := map[string]Image{}
	for _, img := range all {
		byPVC[img.Namespace+"/"+img.PVC] = img
	}
	var targets []Image
	seen := map[string]bool{}
	for _, key := range opts.PVCs {
		ns, name, ok := strings.Cut(key, "/")
		if !ok || ns == "" || name == "" {
			return nil, fmt.Errorf("invalid PVC %q, expected <pvc-namespace>/<pvc>", key)
		}
		img, found := byPVC[key]
		if !found {
			return nil, fmt.Errorf("PVC %q is not a bound RBD volume", key)
		}
		if !seen[key] {
			seen[key] = true
			targets = append(targets, img)
		}
	}
	return targets, nil
}

// enableImage returns a skip reason or an error. Both empty means success.
func (m *Manager) enableImage(ctx context.Context, img Image, dryRun bool) (string, error) {
	info, err := m.info(ctx, img)
	if err != nil {
		return "", err
	}

	// Check 4: never touch a mirrored secondary image.
	if info.isSecondary() {
		return "mirrored secondary image", nil
	}

	missing := info.missing()
	// Snapshots are inspected even when HEAD looks complete: an earlier run
	// may have rebuilt HEAD and then failed on a snapshot.
	snaps, invalidSnaps, err := m.snapshotStates(ctx, img)
	if err != nil {
		return "", err
	}
	rebuildHead, rebuildSnaps := info.hasInvalidFlags(), invalidSnaps
	if len(missing) > 0 {
		// Snapshots taken before the features existed have no usable map.
		rebuildHead, rebuildSnaps = true, snaps
	}
	if len(missing) == 0 && !rebuildHead && len(rebuildSnaps) == 0 {
		m.printf("%s/%s (%s): all features present, nothing to do\n", img.Namespace, img.PVC, img.Name)
		return "", nil
	}

	// Checks 1-3.
	reason, err := m.inUseReason(ctx, img)
	if err != nil {
		return "", err
	}
	if reason != "" {
		return reason, nil
	}
	m.printf("%s/%s (%s): checks passed\n", img.Namespace, img.PVC, img.Name)

	if dryRun {
		for _, f := range missing {
			m.printf("  would enable %s\n", f)
		}
		m.printf("  would rebuild object-map (%s)\n", describeRebuild(rebuildHead, len(rebuildSnaps)))
		return "", nil
	}

	for _, f := range missing {
		if reason, err := m.inUseReason(ctx, img); err != nil || reason != "" {
			return reason, err
		}
		_, err := m.Runner.Rbd(ctx, "feature", "enable", img.Spec(), f)
		switch {
		case err == nil:
			m.printf("  enabled %s\n", f)
		case isAlreadyEnabled(err):
			// Enabling an earlier feature can pull this one in.
			m.printf("  %s already enabled\n", f)
		default:
			return "", fmt.Errorf("enable %s: %w", f, err)
		}
	}

	if rebuildHead {
		if reason, err := m.inUseReason(ctx, img); err != nil || reason != "" {
			return reason, err
		}
		if _, err := m.Runner.Rbd(ctx, "object-map", "rebuild", img.Spec()); err != nil {
			return "", fmt.Errorf("rebuild object-map: %w", err)
		}
	}
	for _, snap := range rebuildSnaps {
		if reason, err := m.inUseReason(ctx, img); err != nil || reason != "" {
			return reason, err
		}
		if _, err := m.Runner.Rbd(ctx, "object-map", "rebuild", img.Spec()+"@"+snap); err != nil {
			return "", fmt.Errorf("rebuild object-map of snapshot %s: %w", snap, err)
		}
	}
	m.printf("  rebuilt object-map (%s)\n", describeRebuild(rebuildHead, len(rebuildSnaps)))

	if err := m.verify(ctx, img); err != nil {
		return "", err
	}
	m.printf("  verified: features ok, no invalid flags\n")
	return "", nil
}

// isAlreadyEnabled reports whether rbd failed only because the feature is already enabled.
func isAlreadyEnabled(err error) bool {
	return err != nil && strings.Contains(err.Error(), "already enabled")
}

// describeRebuild renders what a rebuild covers, e.g. "HEAD + 2 snapshots".
func describeRebuild(head bool, snaps int) string {
	switch {
	case head && snaps == 0:
		return "HEAD"
	case head:
		return fmt.Sprintf("HEAD + %d snapshots", snaps)
	default:
		return fmt.Sprintf("%d snapshots", snaps)
	}
}

// snapshotStates returns the user snapshots of the image and those among them
// whose object-map or fast-diff is flagged invalid.
func (m *Manager) snapshotStates(ctx context.Context, img Image) (all, invalid []string, err error) {
	all, err = m.snapshots(ctx, img)
	if err != nil {
		return nil, nil, err
	}
	for _, snap := range all {
		var info rbdInfo
		if err := m.rbdJSON(ctx, &info, "info", img.Spec()+"@"+snap); err != nil {
			return nil, nil, err
		}
		if info.hasInvalidFlags() {
			invalid = append(invalid, snap)
		}
	}
	return all, invalid, nil
}

func (m *Manager) snapshots(ctx context.Context, img Image) ([]string, error) {
	var snaps []rbdSnap
	if err := m.rbdJSON(ctx, &snaps, "snap", "ls", img.Spec()); err != nil {
		return nil, err
	}
	var names []string
	for _, s := range snaps {
		if s.Namespace != nil && s.Namespace.Type != "" && s.Namespace.Type != "user" {
			continue
		}
		names = append(names, s.Name)
	}
	return names, nil
}

func (m *Manager) verify(ctx context.Context, img Image) error {
	info, err := m.info(ctx, img)
	if err != nil {
		return fmt.Errorf("verify: %w", err)
	}
	if missing := info.missing(); len(missing) > 0 {
		return fmt.Errorf("verify: features still missing: %s", strings.Join(missing, ","))
	}
	if info.hasInvalidFlags() {
		return fmt.Errorf("verify: image still has invalid flags: %s", strings.Join(info.Flags, ","))
	}
	if _, invalid, err := m.snapshotStates(ctx, img); err != nil {
		return fmt.Errorf("verify: %w", err)
	} else if len(invalid) > 0 {
		return fmt.Errorf("verify: snapshots still have invalid flags: %s", strings.Join(invalid, ","))
	}
	n, err := m.watchers(ctx, img)
	if err != nil {
		return fmt.Errorf("verify: %w", err)
	}
	if n > 0 {
		return fmt.Errorf("verify: image has %d watchers after migration", n)
	}
	return nil
}

func (m *Manager) report(res Result) {
	id := fmt.Sprintf("%s/%s (%s)", res.Image.Namespace, res.Image.PVC, res.Image.Name)
	switch {
	case res.Err != nil:
		m.printf("%s: failed: %v\n", id, res.Err)
	case res.Skipped != "":
		m.printf("%s: skipped: %s\n", id, res.Skipped)
	}
}

func (m *Manager) printf(format string, args ...any) {
	if m.Out != nil {
		fmt.Fprintf(m.Out, format, args...)
	}
}

// PrintTable writes images as a table.
func PrintTable(w io.Writer, images []Image) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NAMESPACE\tPVC\tPOOL\tIMAGE\tMISSING\tIN-USE")
	for _, img := range images {
		inUse := "no"
		if img.InUse {
			inUse = "yes (" + img.InUseBy + ")"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			img.Namespace, img.PVC, img.Pool, img.Name, strings.Join(img.Missing, ","), inUse)
	}
	return tw.Flush()
}

// PrintJSON writes images as JSON.
func PrintJSON(w io.Writer, images []Image) error {
	if images == nil {
		images = []Image{}
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(images)
}
