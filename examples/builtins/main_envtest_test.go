// syscall.Kill and SIGINT delivery to the own process need a unix system.

//go:build unix

package main

import (
	"context"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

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

// interruptInterval is how often runMain's cleanup sends SIGINT until main
// returns.
const interruptInterval = 100 * time.Millisecond

// runMain runs main until the test ends, then stops it with the SIGINT it
// waits for, before the API server stops. A failure inside main exits the
// test binary, as it exits the command.
func runMain(t *testing.T) {
	t.Helper()
	// Registered first, so that a SIGINT sent before main listens cannot kill
	// the test binary.
	interrupted := make(chan os.Signal, 1)
	signal.Notify(interrupted, os.Interrupt)
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		main()
	}()
	t.Cleanup(func() {
		defer signal.Stop(interrupted)
		// main may not listen yet when the test ends early, and would miss a
		// single SIGINT: send one until main returns.
		ticker := time.NewTicker(interruptInterval)
		defer ticker.Stop()
		deadline := time.After(waitTimeout)
		for {
			require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGINT))
			select {
			case <-returned:
				return
			case <-deadline:
				t.Error("main did not return after SIGINT")
				return
			case <-ticker.C:
			}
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
