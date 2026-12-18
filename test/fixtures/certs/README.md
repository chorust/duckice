# Loopback TLS fixtures

These certificates are used by the local HTTPS and STAC test servers. The server certificate is restricted to `localhost`, `127.0.0.1` and `::1`. Its private key is intentionally public test material. The CA private key is absent. Only the test extension can opt into this CA through `ICECHUNK_TLS_CA_FILE`.
