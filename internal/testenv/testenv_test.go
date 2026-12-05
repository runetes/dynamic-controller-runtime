package testenv_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"

	"github.com/runetes/dynamic-controller-runtime/internal/testenv"
)

// TestStartServesTheKubernetesAPI proves the envtest binaries start and accept
// writes: a ConfigMap created through the returned config reads back from etcd.
func TestStartServesTheKubernetesAPI(t *testing.T) {
	cfg := testenv.Start(t)

	version, err := discovery.NewDiscoveryClientForConfigOrDie(cfg).ServerVersion()
	require.NoError(t, err)
	t.Logf("kube-apiserver %s is up at %s", version.GitVersion, cfg.Host)

	client := dynamic.NewForConfigOrDie(cfg)
	namespaces := client.Resource(corev1.SchemeGroupVersion.WithResource("namespaces"))
	_, err = namespaces.Create(t.Context(), object("v1", "Namespace", "", "testenv-smoke", nil), metav1.CreateOptions{})
	require.NoError(t, err)

	configMaps := client.Resource(corev1.SchemeGroupVersion.WithResource("configmaps")).Namespace("testenv-smoke")
	_, err = configMaps.Create(t.Context(), object("v1", "ConfigMap", "testenv-smoke", "smoke", map[string]any{"key": "value"}), metav1.CreateOptions{})
	require.NoError(t, err)

	got, err := configMaps.Get(t.Context(), "smoke", metav1.GetOptions{})
	require.NoError(t, err)
	value, _, err := unstructured.NestedString(got.Object, "data", "key")
	require.NoError(t, err)
	assert.Equal(t, "value", value)
}

func object(apiVersion, kind, namespace, name string, data map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": apiVersion,
		"kind":       kind,
		"metadata":   map[string]any{"name": name, "namespace": namespace},
	}}
	if data != nil {
		obj.Object["data"] = data
	}
	return obj
}
