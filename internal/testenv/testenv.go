// Package testenv runs a throwaway etcd and kube-apiserver for one test, from
// the binaries setup-envtest installs, without controller-runtime's envtest.
//
// The kube-apiserver flags follow controller-runtime v0.25.3
// pkg/internal/testing/controlplane/apiserver.go (Apache-2.0, see NOTICE).
package testenv

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"k8s.io/client-go/rest"
)

// AssetsEnv names the directory holding the etcd and kube-apiserver binaries,
// the variable setup-envtest and `make test` set.
const AssetsEnv = "KUBEBUILDER_ASSETS"

const (
	startTimeout = 90 * time.Second
	stopTimeout  = 20 * time.Second
	pollInterval = 100 * time.Millisecond
	probeTimeout = 5 * time.Second
)

// Start runs etcd and kube-apiserver until t ends and returns a config whose
// client certificate is in the system:masters group. It fails t, rather than
// skipping it, when AssetsEnv is unset, so a run without the binaries cannot
// pass by testing nothing.
func Start(t testing.TB) *rest.Config {
	t.Helper()
	assets := os.Getenv(AssetsEnv)
	if assets == "" {
		t.Fatalf("%s is unset: run the tests through `make test`, which installs the envtest binaries", AssetsEnv)
	}
	dir := t.TempDir()

	certs, err := newPKI(dir)
	if err != nil {
		t.Fatalf("generate certificates: %v", err)
	}
	etcdURL := "http://127.0.0.1:" + freePort(t)
	etcd := startProcess(t, filepath.Join(assets, "etcd"),
		"--data-dir="+filepath.Join(dir, "etcd"),
		"--listen-client-urls="+etcdURL,
		"--advertise-client-urls="+etcdURL,
		"--listen-peer-urls=http://127.0.0.1:"+freePort(t),
		"--unsafe-no-fsync=true",
	)
	etcd.waitReady(t, &http.Client{Timeout: probeTimeout}, etcdURL+"/health")

	port := freePort(t)
	cfg := &rest.Config{
		Host: "https://127.0.0.1:" + port,
		TLSClientConfig: rest.TLSClientConfig{
			CAData:   certs.caPEM,
			CertData: certs.clientCertPEM,
			KeyData:  certs.clientKeyPEM,
		},
	}
	apiServer := startProcess(t, filepath.Join(assets, "kube-apiserver"),
		"--etcd-servers="+etcdURL,
		"--bind-address=127.0.0.1",
		"--advertise-address=127.0.0.1",
		// 1.37 refuses a loopback advertise address while it reconciles the
		// endpoints of the default/kubernetes Service, which tests do not need.
		"--endpoint-reconciler-type=none",
		"--secure-port="+port,
		"--cert-dir="+dir,
		"--tls-cert-file="+certs.servingCertFile,
		"--tls-private-key-file="+certs.servingKeyFile,
		"--client-ca-file="+certs.caFile,
		"--authorization-mode=RBAC",
		"--service-cluster-ip-range=10.0.0.0/24",
		"--allow-privileged=true",
		// No controller creates the default ServiceAccount here.
		"--disable-admission-plugins=ServiceAccount",
		"--service-account-issuer="+cfg.Host+"/",
		"--service-account-key-file="+certs.serviceAccountKeyFile,
		"--service-account-signing-key-file="+certs.serviceAccountKeyFile,
	)
	apiServer.waitReady(t, adminHTTPClient(t, certs), cfg.Host+"/readyz")
	return cfg
}

// freePort returns a port nothing listens on now; another process may still
// take it before the server binds it, a race envtest accepts too.
func freePort(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find a free port: %v", err)
	}
	defer l.Close()
	return strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
}

func adminHTTPClient(t testing.TB, certs *pki) *http.Client {
	t.Helper()
	clientCert, err := tls.X509KeyPair(certs.clientCertPEM, certs.clientKeyPEM)
	if err != nil {
		t.Fatalf("load client certificate: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(certs.caPEM)
	return &http.Client{
		Timeout: probeTimeout,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{
			RootCAs:      roots,
			Certificates: []tls.Certificate{clientCert},
		}},
	}
}

type process struct {
	name   string
	output *lockedBuffer
	exited chan struct{}
	err    error // set before exited closes
}

// startProcess starts path with args and stops it when t ends: SIGTERM, then
// SIGKILL after stopTimeout.
func startProcess(t testing.TB, path string, args ...string) *process {
	t.Helper()
	p := &process{name: filepath.Base(path), output: &lockedBuffer{}, exited: make(chan struct{})}
	cmd := exec.Command(path, args...)
	cmd.Stdout, cmd.Stderr = p.output, p.output
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", p.name, err)
	}
	go func() {
		p.err = cmd.Wait()
		close(p.exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.exited:
		case <-time.After(stopTimeout):
			_ = cmd.Process.Kill()
			<-p.exited
		}
	})
	return p
}

// waitReady polls url until it answers 200, and fails t with the process
// output when the process exits first or startTimeout passes.
func (p *process) waitReady(t testing.TB, client *http.Client, url string) {
	t.Helper()
	deadline := time.After(startTimeout)
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	var last error
	for {
		if last = probe(client, url); last == nil {
			return
		}
		select {
		case <-p.exited:
			t.Fatalf("%s exited before %s answered: %v\n%s", p.name, url, p.err, p.output)
		case <-deadline:
			t.Fatalf("%s not ready at %s after %s: %v\n%s", p.name, url, startTimeout, last, p.output)
		case <-tick.C:
		}
	}
}

func probe(client *http.Client, url string) error {
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	return nil
}

// lockedBuffer collects a process's output while the test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
