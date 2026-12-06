// no-domain-slice: package paths mirror controller-runtime's so migrating is an import-path change.
package config

// The precedence cases are controller-runtime v0.25.3's
// pkg/client/config/config_test.go.

import (
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// dieHelperEnv makes the test binary call GetConfigOrDie instead of running
// tests, for TestGetConfigOrDieExitsWhenNoConfigLoads.
const dieHelperEnv = "DRT_CONFIG_DIE_HELPER"

func TestMain(m *testing.M) {
	if os.Getenv(dieHelperEnv) != "" {
		GetConfigOrDie()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// kubeconfigs isolates a test from the machine's kubeconfig sources: no
// --kubeconfig, no $KUBECONFIG, $HOME/.kube/config in a temporary directory,
// and no in-cluster config. It returns the directory holding the files.
func kubeconfigs(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, data := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600))
	}
	origHome, origFlag, origInCluster := clientcmd.RecommendedHomeFile, kubeconfig, loadInClusterConfig
	t.Cleanup(func() {
		clientcmd.RecommendedHomeFile, kubeconfig, loadInClusterConfig = origHome, origFlag, origInCluster
	})
	clientcmd.RecommendedHomeFile = filepath.Join(dir, ".kubeconfig")
	kubeconfig = ""
	loadInClusterConfig = func() (*rest.Config, error) { return nil, rest.ErrNotInCluster }
	t.Setenv(clientcmd.RecommendedConfigPathEnvVar, "")
	require.NoError(t, os.Unsetenv(clientcmd.RecommendedConfigPathEnvVar))
	return dir
}

func setKubeconfigEnv(t *testing.T, dir string, names ...string) {
	t.Helper()
	paths := make([]string, 0, len(names))
	for _, n := range names {
		paths = append(paths, filepath.Join(dir, n))
	}
	t.Setenv(clientcmd.RecommendedConfigPathEnvVar, strings.Join(paths, string(filepath.ListSeparator)))
}

func inCluster() (*rest.Config, error) { return &rest.Config{Host: "from-in-cluster"}, nil }

// host returns the host GetConfigWithContext loads, checking that client-side
// rate limiting is off.
func host(t *testing.T, context string) string {
	t.Helper()
	cfg, err := GetConfigWithContext(context)
	require.NoError(t, err)
	assert.Equal(t, float32(-1), cfg.QPS, "client-side rate limiting is off")
	return cfg.Host
}

var outsideTheCluster = map[string]string{
	"kubeconfig-flag":          genKubeconfig("from-flag"),
	"kubeconfig-multi-context": genKubeconfig("from-multi-env-1", "from-multi-env-2"),
	"kubeconfig-env-1":         genKubeconfig("from-env-1"),
	"kubeconfig-env-2":         genKubeconfig("from-env-2"),
	".kubeconfig":              genKubeconfig("from-home"),
}

func TestGetConfigFailsWhenNoKubeconfigExists(t *testing.T) {
	kubeconfigs(t, nil)

	cfg, err := GetConfig()

	assert.Error(t, err)
	assert.Nil(t, cfg)
}

func TestTheKubeconfigFlagComesFirst(t *testing.T) {
	dir := kubeconfigs(t, outsideTheCluster)
	setKubeconfigEnv(t, dir, "kubeconfig-multi-context")
	loadInClusterConfig = inCluster
	kubeconfig = filepath.Join(dir, "kubeconfig-flag")

	assert.Equal(t, "from-flag", host(t, ""))
}

func TestTheKubeconfigEnvComesBeforeInClusterAndHome(t *testing.T) {
	dir := kubeconfigs(t, outsideTheCluster)
	setKubeconfigEnv(t, dir, "kubeconfig-multi-context")
	loadInClusterConfig = inCluster

	assert.Equal(t, "from-multi-env-1", host(t, ""))
}

func TestInClusterComesBeforeTheHomeFile(t *testing.T) {
	kubeconfigs(t, outsideTheCluster)
	loadInClusterConfig = inCluster

	assert.Equal(t, "from-in-cluster", host(t, ""))
}

func TestTheHomeFileIsTheLastResort(t *testing.T) {
	kubeconfigs(t, outsideTheCluster)

	assert.Equal(t, "from-home", host(t, ""))
}

func TestGetConfigWithContextOverridesTheCurrentContext(t *testing.T) {
	dir := kubeconfigs(t, outsideTheCluster)
	setKubeconfigEnv(t, dir, "kubeconfig-multi-context")

	assert.Equal(t, "from-multi-env-2", host(t, "from-multi-env-2"))
}

func TestTheKubeconfigEnvMayListSeveralFiles(t *testing.T) {
	dir := kubeconfigs(t, outsideTheCluster)
	setKubeconfigEnv(t, dir, "kubeconfig-env-1", "kubeconfig-env-2")

	assert.Equal(t, "from-env-2", host(t, "from-env-2"))
}

func TestAnExplicitQPSIsKept(t *testing.T) {
	kubeconfigs(t, outsideTheCluster)
	loadInClusterConfig = func() (*rest.Config, error) { return &rest.Config{Host: "h", QPS: 5}, nil }

	cfg, err := GetConfig()

	require.NoError(t, err)
	assert.Equal(t, float32(5), cfg.QPS)
}

func TestRegisterFlagsAddsKubeconfigToTheFlagSet(t *testing.T) {
	kubeconfigs(t, nil)
	fs := flag.NewFlagSet("test", flag.ContinueOnError)

	RegisterFlags(fs)
	require.NoError(t, fs.Parse([]string{"--kubeconfig", "/some/path"}))

	assert.Equal(t, "/some/path", kubeconfig)
}

func TestRegisterFlagsReadsAKubeconfigFlagAlreadyRegistered(t *testing.T) {
	kubeconfigs(t, nil)
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.String(KubeconfigFlagName, "/registered/elsewhere", "")

	RegisterFlags(fs)

	assert.Equal(t, "/registered/elsewhere", kubeconfig)
}

func TestTheKubeconfigFlagIsOnTheCommandLine(t *testing.T) {
	assert.NotNil(t, flag.CommandLine.Lookup(KubeconfigFlagName))
}

func TestGetConfigOrDieReturnsTheConfig(t *testing.T) {
	kubeconfigs(t, outsideTheCluster)

	assert.Equal(t, "from-home", GetConfigOrDie().Host)
}

func TestGetConfigOrDieExitsWhenNoConfigLoads(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), dieHelperEnv+"=1",
		clientcmd.RecommendedConfigPathEnvVar+"="+filepath.Join(dir, "missing"),
		"HOME="+dir)

	out, err := cmd.CombinedOutput()

	var exit *exec.ExitError
	require.True(t, errors.As(err, &exit), "GetConfigOrDie returned: %v\n%s", err, out)
	assert.Equal(t, 1, exit.ExitCode(), "%s", out)
}

func genKubeconfig(contexts ...string) string {
	var sb strings.Builder
	sb.WriteString("apiVersion: v1\nkind: Config\nclusters:\n")
	for _, ctx := range contexts {
		sb.WriteString("- cluster:\n    server: " + ctx + "\n  name: " + ctx + "\n")
	}
	sb.WriteString("contexts:\n")
	for _, ctx := range contexts {
		sb.WriteString("- context:\n    cluster: " + ctx + "\n    user: " + ctx + "\n  name: " + ctx + "\n")
	}
	sb.WriteString("users:\n")
	for _, ctx := range contexts {
		sb.WriteString("- name: " + ctx + "\n")
	}
	if len(contexts) > 0 {
		sb.WriteString("current-context: " + contexts[0] + "\n")
	}
	return sb.String()
}
