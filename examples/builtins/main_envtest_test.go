// Stopping main with SIGINT needs a unix system.

//go:build unix

package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/runetes/dynamic-controller-runtime/internal/testenv"
)

const waitTimeout = 30 * time.Second

// writeKubeconfig writes cfg as the only kubeconfig main loads.
func writeKubeconfig(t *testing.T, cfg *rest.Config) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, clientcmd.WriteToFile(clientcmdapi.Config{
		Clusters:       map[string]*clientcmdapi.Cluster{"envtest": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{"admin": {ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData}},
		Contexts:       map[string]*clientcmdapi.Context{"envtest": {Cluster: "envtest", AuthInfo: "admin"}},
		CurrentContext: "envtest",
	}, path))
	t.Setenv(clientcmd.RecommendedConfigPathEnvVar, path)
}

// runMainEnv makes the test binary run main instead of the tests.
const runMainEnv = "BUILTINS_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// runMain runs main, in the test binary re-run as a child process because
// signals.SetupSignalHandler is once per process and exits it on a second
// signal, until the test ends. It then stops main with one SIGINT, before
// the API server stops, and expects it to return. A test that failed may
// end before main listens, so the child is then killed instead.
func runMain(t *testing.T) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), runMainEnv+"=1")
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	require.NoError(t, cmd.Start())
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() {
		if t.Failed() {
			_ = cmd.Process.Kill()
			<-exited
			t.Logf("main's output:\n%s", output.String())
			return
		}
		require.NoError(t, cmd.Process.Signal(syscall.SIGINT))
		select {
		case err := <-exited:
			assert.NoError(t, err, "main's output:\n%s", output.String())
		case <-time.After(waitTimeout):
			_ = cmd.Process.Kill()
			<-exited
			t.Errorf("main did not return after SIGINT; its output:\n%s", output.String())
		}
	})
}

func replicaSet(name string) *appsv1.ReplicaSet {
	labels := map[string]string{"app": name}
	return &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: appsv1.ReplicaSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "app"}}},
			},
		},
	}
}

func TestTheExampleLabelsEveryReplicaSetHelloWorld(t *testing.T) {
	cfg := testenv.Start(t)
	writeKubeconfig(t, cfg)
	replicaSets := kubernetes.NewForConfigOrDie(cfg).AppsV1().ReplicaSets("default")
	runMain(t)

	_, err := replicaSets.Create(context.Background(), replicaSet("web"), metav1.CreateOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		rs, err := replicaSets.Get(context.Background(), "web", metav1.GetOptions{})
		return err == nil && rs.Labels["hello"] == "world"
	}, waitTimeout, 100*time.Millisecond, "the ReplicaSet is labelled hello=world")
}
