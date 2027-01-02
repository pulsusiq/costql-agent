module github.com/pulsusiq/costql-agent

go 1.27.2

// The toolchain CI builds and scans with (setup-go reads this line): the newest 1.27 patch,
// whose standard library has no known called vulnerability.
toolchain go1.27.5

require (
	github.com/gowebpki/jcs v1.0.2
	github.com/parquet-go/parquet-go v0.34.0
	golang.org/x/oauth2 v0.37.0
	gopkg.in/yaml.v3 v3.0.1
)

require (
	cloud.google.com/go/compute/metadata v0.3.0 // indirect
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/parquet-go/bitpack v1.1.1 // indirect
	github.com/parquet-go/jsonlite v1.5.7 // indirect
	github.com/pierrec/lz4/v4 v4.1.35 // indirect
	github.com/twpayne/go-geom v1.6.1 // indirect
	golang.org/x/sys v0.48.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)
