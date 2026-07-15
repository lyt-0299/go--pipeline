package agentgrpc

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc/credentials"
)

type ClientTLSFiles struct {
	CAFile     string
	CertFile   string
	KeyFile    string
	ServerName string
}

// BuildClientTLSCredentials turns deployment-owned certificate files into
// gRPC transport credentials. The returned object is owned by ClientConn.
func BuildClientTLSCredentials(files ClientTLSFiles) (credentials.TransportCredentials, error) {
	if strings.TrimSpace(files.CAFile) == "" || strings.TrimSpace(files.ServerName) == "" {
		return nil, errors.New("agent CA file and ServerName are required")
	}
	if (files.CertFile == "") != (files.KeyFile == "") {
		return nil, errors.New("agent client certificate and key must be configured together")
	}
	caPEM, err := os.ReadFile(files.CAFile)
	if err != nil {
		return nil, fmt.Errorf("read agent CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("agent CA file contains no usable certificate")
	}
	configuration := &tls.Config{RootCAs: roots, ServerName: files.ServerName, MinVersion: tls.VersionTLS12}
	if files.CertFile != "" {
		certificate, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load agent client certificate: %w", err)
		}
		configuration.Certificates = []tls.Certificate{certificate}
	}
	return credentials.NewTLS(configuration), nil
}
