package agentgrpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	agentv1 "gitee.com/nanchu7653072/go-pipeline-agent/gen/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type testPKI struct {
	caFile, certFile, keyFile string
	caCert                    *x509.Certificate
	caKey                     *ecdsa.PrivateKey
}

func createTestCA(t *testing.T, name string) testPKI {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	caFile := filepath.Join(directory, "ca.pem")
	writePEM(t, caFile, "CERTIFICATE", der)
	return testPKI{caFile: caFile, caCert: certificate, caKey: key}
}

func (p testPKI) issue(t *testing.T, name string, dnsNames []string, usage x509.ExtKeyUsage) testPKI {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: name}, DNSNames: dnsNames,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
	der, err := x509.CreateCertificate(rand.Reader, template, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	certificateFile := filepath.Join(directory, "certificate.pem")
	keyFile := filepath.Join(directory, "key.pem")
	writePEM(t, certificateFile, "CERTIFICATE", der)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, keyFile, "PRIVATE KEY", keyDER)
	return testPKI{caFile: p.caFile, certFile: certificateFile, keyFile: keyFile, caCert: p.caCert, caKey: p.caKey}
}

func writePEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

func startMTLSTestServer(t *testing.T, ca testPKI, serverIdentity testPKI) string {
	t.Helper()
	serverCertificate, err := tls.LoadX509KeyPair(serverIdentity.certFile, serverIdentity.keyFile)
	if err != nil {
		t.Fatal(err)
	}
	clientRoots := x509.NewCertPool()
	clientRoots.AddCert(ca.caCert)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCertificate}, ClientCAs: clientRoots,
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12,
	})))
	agentv1.RegisterAgentExecutorServiceServer(server, &testAgentServer{token: clientTestToken})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})
	return listener.Addr().String()
}

func TestClientMTLSSuccessWrongCAAndSAN(t *testing.T) {
	ca := createTestCA(t, "test-root")
	serverIdentity := ca.issue(t, "agent.test", []string{"agent.test"}, x509.ExtKeyUsageServerAuth)
	clientIdentity := ca.issue(t, "pipeline.test", nil, x509.ExtKeyUsageClientAuth)
	address := startMTLSTestServer(t, ca, serverIdentity)

	for _, test := range []struct {
		name       string
		caFile     string
		serverName string
		wantError  bool
	}{
		{name: "success", caFile: ca.caFile, serverName: "agent.test"},
		{name: "wrong CA", caFile: createTestCA(t, "wrong-root").caFile, serverName: "agent.test", wantError: true},
		{name: "SAN mismatch", caFile: ca.caFile, serverName: "other-agent.test", wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			transportCredentials, err := BuildClientTLSCredentials(ClientTLSFiles{
				CAFile: test.caFile, CertFile: clientIdentity.certFile, KeyFile: clientIdentity.keyFile, ServerName: test.serverName,
			})
			if err != nil {
				t.Fatal(err)
			}
			client, err := NewClient(ClientConfig{Token: clientTestToken, Timeout: 300 * time.Millisecond, TransportCredentials: transportCredentials})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			_, err = client.Snapshot(context.Background(), address, 1, 1)
			if (err != nil) != test.wantError {
				t.Fatalf("Snapshot error=%v wantError=%v", err, test.wantError)
			}
		})
	}
}
