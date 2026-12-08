package fastdiff

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

const (
	infoNone = `{"features":["layering"],"flags":[]}`
	infoAll  = `{"features":["layering","exclusive-lock","object-map","fast-diff"],"flags":[]}`
	infoBad  = `{"features":["layering","exclusive-lock","object-map","fast-diff"],"flags":["object map invalid"]}`
	noWatch  = `{"watchers":[]}`
	oneWatch = `{"watchers":[{"address":"10.0.0.1:0/1"}]}`
)

// fakeRunner serves canned output keyed by the joined rbd args and records
// every call.
type fakeRunner struct {
	out   map[string]string
	errs  map[string]error
	calls []string
	// onCall lets a test change state after a given call.
	onCall func(call string)
}

func (f *fakeRunner) Rbd(_ context.Context, args ...string) (string, error) {
	call := strings.Join(args, " ")
	f.calls = append(f.calls, call)
	if f.onCall != nil {
		f.onCall(call)
	}
	if err := f.errs[call]; err != nil {
		return "", err
	}
	return f.out[call], nil
}

func (f *fakeRunner) mutations() []string {
	var m []string
	for _, c := range f.calls {
		if strings.HasPrefix(c, "feature enable") || strings.HasPrefix(c, "object-map rebuild") {
			m = append(m, c)
		}
	}
	return m
}

func pv(name, ns, pvc, image string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: ns, Name: pvc},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver:           "openshift-storage.rbd.csi.ceph.com",
				VolumeAttributes: map[string]string{"imageName": image, "pool": "pool1"},
			}},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
}

func pod(ns, name, pvc string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name:         "v",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc}},
		}}},
		Status: corev1.PodStatus{Phase: phase},
	}
}

func attachment(pvName, node string) *storagev1.VolumeAttachment {
	return &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "va-" + pvName},
		Spec: storagev1.VolumeAttachmentSpec{
			NodeName: node,
			Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvName},
		},
	}
}

func newMgr(runner *fakeRunner, objs ...runtime.Object) (*Manager, *bytes.Buffer) {
	out := &bytes.Buffer{}
	return &Manager{Kube: fake.NewClientset(objs...), Runner: runner, Out: out}, out
}

func baseOut() map[string]string {
	return map[string]string{
		"info pool1/img1 --format json":    infoNone,
		"status pool1/img1 --format json":  noWatch,
		"snap ls pool1/img1 --format json": `[{"name":"s1","namespace":{"type":"user"}},{"name":"trash1","namespace":{"type":"trash"}},{"name":"s2"}]`,
		"info pool1/img1@s1 --format json": infoAll,
		"info pool1/img1@s2 --format json": infoAll,
	}
}

func TestImageFromPV(t *testing.T) {
	p := pv("pv1", "ns", "pvc", "img1")
	p.Spec.CSI.Driver = "openshift-storage.cephfs.csi.ceph.com"
	_, ok := imageFromPV(*p)
	assert.False(t, ok, "cephfs volume")

	p = pv("pv1", "ns", "pvc", "")
	_, ok = imageFromPV(*p)
	assert.False(t, ok, "static PV without imageName")

	p = pv("pv1", "ns", "pvc", "img1")
	p.Spec.CSI.VolumeAttributes["radosNamespace"] = "rns"
	img, ok := imageFromPV(*p)
	require.True(t, ok)
	assert.Equal(t, "pool1/rns/img1", img.Spec())
}

func TestListReportsMissingAndInUse(t *testing.T) {
	r := &fakeRunner{out: map[string]string{
		"info pool1/img1 --format json":   infoNone,
		"info pool1/img2 --format json":   infoAll,
		"info pool1/img3 --format json":   infoNone,
		"status pool1/img1 --format json": noWatch,
		"status pool1/img3 --format json": noWatch,
	}}
	m, _ := newMgr(r,
		pv("pv1", "app1", "db", "img1"), pv("pv2", "app1", "full", "img2"), pv("pv3", "app2", "logs", "img3"),
		pod("app1", "db-0", "db", corev1.PodRunning),
	)

	images, err := m.List(context.Background(), ListOptions{})
	require.NoError(t, err)
	require.Len(t, images, 2)
	assert.Equal(t, "db", images[0].PVC)
	assert.True(t, images[0].InUse)
	assert.Contains(t, images[0].InUseBy, "mounted by pod app1/db-0")
	assert.Equal(t, RequiredFeatures, images[0].Missing)
	assert.Equal(t, "logs", images[1].PVC)
	assert.False(t, images[1].InUse)

	images, err = m.List(context.Background(), ListOptions{PVCNamespace: "app2"})
	require.NoError(t, err)
	require.Len(t, images, 1)

	var buf bytes.Buffer
	require.NoError(t, PrintTable(&buf, images))
	assert.Contains(t, buf.String(), "exclusive-lock,object-map,fast-diff")
	buf.Reset()
	require.NoError(t, PrintJSON(&buf, nil))
	assert.Equal(t, "[]", strings.TrimSpace(buf.String()))
}

func TestEnableRunsInOrderAndRebuildsSnapshots(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	// After the last feature is enabled the image reports everything present.
	r.onCall = func(call string) {
		if call == "feature enable pool1/img1 fast-diff" {
			r.out["info pool1/img1 --format json"] = infoAll
		}
	}
	m, out := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.NoError(t, res[0].Err)
	assert.Empty(t, res[0].Skipped)
	assert.Equal(t, []string{
		"feature enable pool1/img1 exclusive-lock",
		"feature enable pool1/img1 object-map",
		"feature enable pool1/img1 fast-diff",
		"object-map rebuild pool1/img1",
		"object-map rebuild pool1/img1@s1",
		"object-map rebuild pool1/img1@s2",
	}, r.mutations())
	assert.Contains(t, out.String(), "verified")
}

func TestEnableOnlyMissingFeatures(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	r.out["info pool1/img1 --format json"] = `{"features":["layering","exclusive-lock"],"flags":[]}`
	r.onCall = func(call string) {
		if call == "feature enable pool1/img1 fast-diff" {
			r.out["info pool1/img1 --format json"] = infoAll
		}
	}
	m, _ := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	_, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(r.mutations()), 2)
	assert.Equal(t, "feature enable pool1/img1 object-map", r.mutations()[0])
	assert.Equal(t, "feature enable pool1/img1 fast-diff", r.mutations()[1])
}

func TestEnableIsNoopWhenComplete(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	r.out["info pool1/img1 --format json"] = infoAll
	m, out := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	assert.NoError(t, res[0].Err)
	assert.Empty(t, r.mutations())
	assert.Contains(t, out.String(), "nothing to do")
}

func TestEnableRebuildsOnlyInvalidMaps(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	r.out["info pool1/img1 --format json"] = infoBad
	r.out["info pool1/img1@s2 --format json"] = infoBad
	r.onCall = func(call string) {
		switch call {
		case "object-map rebuild pool1/img1":
			r.out["info pool1/img1 --format json"] = infoAll
		case "object-map rebuild pool1/img1@s2":
			r.out["info pool1/img1@s2 --format json"] = infoAll
		}
	}
	m, _ := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	assert.NoError(t, res[0].Err)
	// s1 is already valid and is left alone.
	assert.Equal(t, []string{
		"object-map rebuild pool1/img1",
		"object-map rebuild pool1/img1@s2",
	}, r.mutations())
}

func TestEnableSkips(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*fakeRunner) []runtime.Object
		reason string
	}{
		{"pod", func(*fakeRunner) []runtime.Object {
			return []runtime.Object{pod("app2", "p", "logs", corev1.PodRunning)}
		}, "mounted by pod"},
		{"volumeattachment", func(*fakeRunner) []runtime.Object {
			return []runtime.Object{attachment("pv1", "node-2")}
		}, "attached to node node-2"},
		{"watchers", func(r *fakeRunner) []runtime.Object {
			r.out["status pool1/img1 --format json"] = oneWatch
			return nil
		}, "mapped (1 watchers)"},
		{"mirror secondary", func(r *fakeRunner) []runtime.Object {
			r.out["info pool1/img1 --format json"] = `{"features":["layering"],"mirroring":{"state":"enabled","primary":false}}`
			return nil
		}, "mirrored secondary"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &fakeRunner{out: baseOut()}
			objs := append([]runtime.Object{pv("pv1", "app2", "logs", "img1")}, tt.mutate(r)...)
			m, _ := newMgr(r, objs...)

			res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
			require.NoError(t, err)
			require.Len(t, res, 1)
			assert.NoError(t, res[0].Err)
			assert.Contains(t, res[0].Skipped, tt.reason)
			assert.Empty(t, r.mutations())
		})
	}
}

func TestSucceededPodDoesNotBlock(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	r.onCall = func(call string) {
		if call == "feature enable pool1/img1 fast-diff" {
			r.out["info pool1/img1 --format json"] = infoAll
		}
	}
	m, _ := newMgr(r, pv("pv1", "app2", "logs", "img1"), pod("app2", "job", "logs", corev1.PodSucceeded))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	assert.Empty(t, res[0].Skipped)
	assert.NoError(t, res[0].Err)
}

func TestEnableStopsWhenImageGetsMappedMidway(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	m, _ := newMgr(r, pv("pv1", "app2", "logs", "img1"))
	// A watcher appears right after the first feature is enabled.
	r.onCall = func(call string) {
		if call == "feature enable pool1/img1 exclusive-lock" {
			r.out["status pool1/img1 --format json"] = oneWatch
		}
	}

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	assert.Contains(t, res[0].Skipped, "mapped")
	assert.Equal(t, []string{"feature enable pool1/img1 exclusive-lock"}, r.mutations())
}

func TestEnableDryRun(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	m, out := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}, DryRun: true})
	require.NoError(t, err)
	assert.NoError(t, res[0].Err)
	assert.Empty(t, r.mutations())
	assert.Contains(t, out.String(), "would enable exclusive-lock")
	assert.Contains(t, out.String(), "HEAD + 2 snapshots")
}

func TestEnableReportsVerifyFailure(t *testing.T) {
	r := &fakeRunner{out: baseOut()} // info keeps reporting no features
	m, _ := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	require.Error(t, res[0].Err)
	assert.Contains(t, res[0].Err.Error(), "verify: features still missing")
}

func TestEnableCommandError(t *testing.T) {
	r := &fakeRunner{out: baseOut(), errs: map[string]error{
		"feature enable pool1/img1 object-map": errors.New("boom"),
	}}
	m, _ := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	require.Error(t, res[0].Err)
	assert.Contains(t, res[0].Err.Error(), "enable object-map")
}

func TestEnableAll(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	r.out["info pool1/img1 --format json"] = infoAll
	m, _ := newMgr(r, pv("pv1", "a", "x", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{All: true})
	require.NoError(t, err)
	assert.Len(t, res, 1)
}

func TestEnableValidation(t *testing.T) {
	m, _ := newMgr(&fakeRunner{out: baseOut()}, pv("pv1", "a", "x", "img1"))

	_, err := m.Enable(context.Background(), EnableOptions{})
	assert.ErrorContains(t, err, "--all")

	_, err = m.Enable(context.Background(), EnableOptions{PVCs: []string{"nopvc"}})
	assert.ErrorContains(t, err, "invalid PVC")

	_, err = m.Enable(context.Background(), EnableOptions{PVCs: []string{"a/missing"}})
	assert.ErrorContains(t, err, "not a bound RBD volume")
}

func TestEnableRefusesInHostedMode(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	m, _ := newMgr(r, pv("pv1", "a", "x", "img1"))
	m.IsHosted = func(context.Context) (bool, error) { return true, nil }

	_, err := m.Enable(context.Background(), EnableOptions{All: true})
	assert.ErrorContains(t, err, "hosted")
	assert.Empty(t, r.calls)
}

func TestEnableToleratesFeatureAlreadyEnabled(t *testing.T) {
	r := &fakeRunner{out: baseOut(), errs: map[string]error{
		"feature enable pool1/img1 fast-diff": errors.New("(22) Invalid argument: one or more requested features are already enabled"),
	}}
	m, _ := newMgr(r, pv("pv1", "app2", "logs", "img1"))
	// After object-map is enabled, fast-diff shows up as enabled too.
	r.onCall = func(call string) {
		switch call {
		case "feature enable pool1/img1 object-map":
			r.out["info pool1/img1 --format json"] = `{"features":["layering","exclusive-lock","object-map","fast-diff"],"flags":["object map invalid","fast diff invalid"]}`
		case "object-map rebuild pool1/img1@s2":
			r.out["info pool1/img1 --format json"] = infoAll
		}
	}

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	assert.NoError(t, res[0].Err)
	assert.Contains(t, r.mutations(), "object-map rebuild pool1/img1")
}

// A previous run rebuilt HEAD, then failed on a snapshot: HEAD is clean but a
// snapshot map is still invalid. The next run must finish the snapshot.
func TestEnableResumesInvalidSnapshotAfterInterruptedRun(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	r.out["info pool1/img1 --format json"] = infoAll
	r.out["info pool1/img1@s2 --format json"] = infoBad
	r.onCall = func(call string) {
		if call == "object-map rebuild pool1/img1@s2" {
			r.out["info pool1/img1@s2 --format json"] = infoAll
		}
	}
	m, out := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	assert.NoError(t, res[0].Err)
	assert.Equal(t, []string{"object-map rebuild pool1/img1@s2"}, r.mutations())
	assert.Contains(t, out.String(), "rebuilt object-map (1 snapshots)")
	assert.NotContains(t, out.String(), "nothing to do")
}

func TestEnableFailsVerifyWhenSnapshotStillInvalid(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	r.out["info pool1/img1 --format json"] = infoAll
	r.out["info pool1/img1@s1 --format json"] = infoBad // rebuild does not fix it
	m, _ := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	res, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}})
	require.NoError(t, err)
	require.Error(t, res[0].Err)
	assert.Contains(t, res[0].Err.Error(), "verify: snapshots still have invalid flags: s1")
}

func TestEnableDryRunReportsInvalidSnapshots(t *testing.T) {
	r := &fakeRunner{out: baseOut()}
	r.out["info pool1/img1 --format json"] = infoAll
	r.out["info pool1/img1@s1 --format json"] = infoBad
	m, out := newMgr(r, pv("pv1", "app2", "logs", "img1"))

	_, err := m.Enable(context.Background(), EnableOptions{PVCs: []string{"app2/logs"}, DryRun: true})
	require.NoError(t, err)
	assert.Empty(t, r.mutations())
	assert.Contains(t, out.String(), "would rebuild object-map (1 snapshots)")
}
