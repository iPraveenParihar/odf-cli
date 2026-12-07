package fastdiff

import (
	"context"
	"fmt"
	"os"

	"github.com/red-hat-storage/odf-cli/cmd/odf/root"
	fd "github.com/red-hat-storage/odf-cli/pkg/odf/fastdiff"
	"github.com/rook/kubectl-rook-ceph/pkg/exec"
	"github.com/rook/kubectl-rook-ceph/pkg/logging"
	"github.com/spf13/cobra"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
)

// FastDiffCmd manages RBD image features of PVCs.
var FastDiffCmd = &cobra.Command{
	Use:   "fast-diff",
	Short: "Enable exclusive-lock, object-map and fast-diff on RBD PVC images",
	Args:  cobra.NoArgs,
}

var listCmd = &cobra.Command{
	Use:     "ls",
	Short:   "List RBD PVCs whose image is missing exclusive-lock, object-map or fast-diff",
	Example: "odf fast-diff ls --pvc-namespace app1 -o json",
	Args:    cobra.NoArgs,
	Run: func(cmd *cobra.Command, args []string) {
		pool, _ := cmd.Flags().GetString("pool")
		radosNS, _ := cmd.Flags().GetString("rados-namespace")
		pvcNS, _ := cmd.Flags().GetString("pvc-namespace")
		output, _ := cmd.Flags().GetString("output")
		if output != "table" && output != "json" {
			logging.Fatal(fmt.Errorf("invalid output format %q, expected table or json", output))
		}

		images, err := newManager().List(cmd.Context(), fd.ListOptions{
			Pool:           pool,
			RadosNamespace: radosNS,
			PVCNamespace:   pvcNS,
		})
		if err != nil {
			logging.Fatal(err)
		}
		if output == "json" {
			err = fd.PrintJSON(os.Stdout, images)
		} else {
			err = fd.PrintTable(os.Stdout, images)
		}
		if err != nil {
			logging.Fatal(err)
		}
	},
}

var enableCmd = &cobra.Command{
	Use:   "enable <pvc-namespace>/<pvc> [...] | --all",
	Short: "Enable exclusive-lock, object-map and fast-diff on RBD images that are not in use",
	Long: `Enable exclusive-lock, object-map and fast-diff on the RBD images of the given PVCs
and rebuild their object-maps. Images that are mounted, attached, mapped or are
mirrored secondaries are skipped with a reason. Re-running is safe.`,
	Example: "odf fast-diff enable app2/logs --dry-run",
	Run: func(cmd *cobra.Command, args []string) {
		all, _ := cmd.Flags().GetBool("all")
		dryRun, _ := cmd.Flags().GetBool("dry-run")
		if all && len(args) > 0 {
			logging.Fatal(fmt.Errorf("--all cannot be combined with explicit PVCs"))
		}

		results, err := newManager().Enable(cmd.Context(), fd.EnableOptions{
			PVCs:   args,
			All:    all,
			DryRun: dryRun,
		})
		if err != nil {
			logging.Fatal(err)
		}
		failed := 0
		for _, r := range results {
			if r.Err != nil {
				failed++
			}
		}
		if failed > 0 {
			logging.Fatal(fmt.Errorf("%d of %d images failed", failed, len(results)))
		}
	},
}

func newManager() *fd.Manager {
	return &fd.Manager{
		Kube:     root.ClientSets.Kube,
		Runner:   operatorPodRunner{},
		IsHosted: isHosted,
		Out:      os.Stdout,
	}
}

// operatorPodRunner runs rbd inside the rook operator pod.
type operatorPodRunner struct{}

func (operatorPodRunner) Rbd(ctx context.Context, args ...string) (string, error) {
	return exec.RunCommandInOperatorPod(ctx, root.ClientSets, "rbd", args,
		root.OperatorNamespace, root.StorageClusterNamespace, true)
}

// isHosted detects provider mode: an external StorageConsumer exists. The
// built-in consumer named "internal" is created on every cluster and is not
// hosted mode. To find the namespace of a returned item we use its meta.
func isHosted(ctx context.Context) (bool, error) {
	items, err := root.ClientSets.ListResourcesDynamically(ctx,
		"ocs.openshift.io", "v1alpha1", "storageconsumers", "")
	if meta.IsNoMatchError(err) {
		// CRD not installed: not hosted mode (or consumer API absent).
		return false, nil
	}
	if err != nil {
		// Retry scoped to the storage namespace in case cluster-wide list is denied.
		items, err = root.ClientSets.ListResourcesDynamically(ctx,
			"ocs.openshift.io", "v1alpha1", "storageconsumers", root.StorageClusterNamespace)
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	for _, item := range items {
		if item.GetName() != "internal" {
			return true, nil
		}
	}
	return false, nil
}

func init() {
	FastDiffCmd.AddCommand(listCmd)
	FastDiffCmd.AddCommand(enableCmd)

	listCmd.Flags().String("pool", "", "Only list images in this pool")
	listCmd.Flags().String("rados-namespace", "", "Only list images in this RADOS namespace")
	listCmd.Flags().String("pvc-namespace", "", "Only list PVCs in this namespace")
	listCmd.Flags().StringP("output", "o", "table", "Output format: table|json")

	enableCmd.Flags().Bool("all", false, "Process every RBD PVC that is missing features")
	enableCmd.Flags().Bool("dry-run", false, "Run the checks and print what would be done without changing anything")
}
