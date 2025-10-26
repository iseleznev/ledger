#!/bin/bash

#
# Development Certificate Generation Script for Ledger Service
#
# This script generates self-signed certificates for local TLS development.
# WARNING: Do NOT use these certificates in production!
#

set -e  # Exit on error

# Configuration
CERT_DIR="${1:-./certs}"
HOSTNAME="${2:-localhost}"
VALIDITY_DAYS_CA=3650   # 10 years for CA
VALIDITY_DAYS_CERT=365  # 1 year for server/client certs

echo "============================================"
echo "Ledger Service - Development Certificate Generator"
echo "============================================"
echo "Certificate directory: $CERT_DIR"
echo "Hostname: $HOSTNAME"
echo "============================================"
echo ""

# Check if OpenSSL is installed
if ! command -v openssl &> /dev/null; then
    echo "ERROR: OpenSSL is not installed!"
    echo "Please install OpenSSL:"
    echo "  macOS:   brew install openssl"
    echo "  Ubuntu:  sudo apt-get install openssl"
    echo "  CentOS:  sudo yum install openssl"
    exit 1
fi

echo "OpenSSL version: $(openssl version)"
echo ""

# Create certificate directory
mkdir -p "$CERT_DIR"
cd "$CERT_DIR"

echo "Step 1/3: Generating CA certificate..."
echo "---------------------------------------"

# Generate CA private key (RSA 4096-bit)
openssl genrsa -out ca.key 4096

# Generate self-signed CA certificate
openssl req -x509 -new -nodes \
    -key ca.key \
    -sha256 \
    -days $VALIDITY_DAYS_CA \
    -out ca.crt \
    -subj "/C=US/ST=CA/L=SanFrancisco/O=LedgerService/OU=Development/CN=LedgerService Dev CA"

echo "✓ CA certificate generated"
echo ""

echo "Step 2/3: Generating server certificate..."
echo "------------------------------------------"

# Generate server private key (RSA 2048-bit)
openssl genrsa -out server.key 2048

# Generate Certificate Signing Request (CSR)
openssl req -new \
    -key server.key \
    -out server.csr \
    -subj "/C=US/ST=CA/L=SanFrancisco/O=LedgerService/OU=Development/CN=$HOSTNAME"

# Create extension file for Subject Alternative Name (SAN)
cat > server.ext <<EOF
subjectAltName = DNS:$HOSTNAME,DNS:localhost,IP:127.0.0.1
extendedKeyUsage = serverAuth
keyUsage = digitalSignature, keyEncipherment
EOF

# Sign server certificate with CA
openssl x509 -req \
    -in server.csr \
    -CA ca.crt \
    -CAkey ca.key \
    -CAcreateserial \
    -out server.crt \
    -days $VALIDITY_DAYS_CERT \
    -sha256 \
    -extfile server.ext

# Clean up temporary files
rm -f server.csr server.ext ca.srl

echo "✓ Server certificate generated"
echo ""

echo "Step 3/3: Generating client certificate..."
echo "------------------------------------------"

# Generate client private key (RSA 2048-bit)
openssl genrsa -out client.key 2048

# Generate Certificate Signing Request (CSR)
openssl req -new \
    -key client.key \
    -out client.csr \
    -subj "/C=US/ST=CA/L=SanFrancisco/O=LedgerService/OU=Development/CN=LedgerService Client"

# Create extension file for client authentication
cat > client.ext <<EOF
extendedKeyUsage = clientAuth
keyUsage = digitalSignature
EOF

# Sign client certificate with CA
openssl x509 -req \
    -in client.csr \
    -CA ca.crt \
    -CAkey ca.key \
    -CAcreateserial \
    -out client.crt \
    -days $VALIDITY_DAYS_CERT \
    -sha256 \
    -extfile client.ext

# Clean up temporary files
rm -f client.csr client.ext ca.srl

echo "✓ Client certificate generated"
echo ""

echo "============================================"
echo "Certificate generation complete!"
echo "============================================"
echo ""
echo "Generated files in $CERT_DIR:"
echo "  ca.crt, ca.key       - Certificate Authority"
echo "  server.crt, server.key - Server certificate"
echo "  client.crt, client.key - Client certificate"
echo ""
echo "Certificate information:"
echo "------------------------"
openssl x509 -in ca.crt -noout -subject -dates
openssl x509 -in server.crt -noout -subject -dates
openssl x509 -in client.crt -noout -subject -dates
echo ""
echo "Verify server certificate:"
echo "  openssl verify -CAfile $CERT_DIR/ca.crt $CERT_DIR/server.crt"
echo ""
echo "Verify client certificate:"
echo "  openssl verify -CAfile $CERT_DIR/ca.crt $CERT_DIR/client.crt"
echo ""
echo "Test TLS connection:"
echo "  # Start server with TLS"
echo "  # Then test with:"
echo "  openssl s_client -connect localhost:8080 -CAfile $CERT_DIR/ca.crt"
echo ""
echo "⚠️  WARNING: These are self-signed certificates for DEVELOPMENT ONLY!"
echo "   DO NOT use in production!"
echo ""