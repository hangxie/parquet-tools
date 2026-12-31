package io

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/parquet-tools/parquet-go"
	pqazblob "github.com/parquet-tools/parquet-go/source/azblob"
	"github.com/parquet-tools/parquet-go/source/gcs"
	pqs3 "github.com/parquet-tools/parquet-go/source/s3"
)

const (
	// writerColumnKeyFooterSentinel is the --writer-column-key VALUE that
	// selects ENCRYPTION_WITH_FOOTER_KEY for a column. The leading "@" is
	// outside the base64 alphabet, so the sentinel cannot collide with any
	// valid base64-encoded key value.
	writerColumnKeyFooterSentinel = "@footer-key"
)

// WriterEncryptionAlgorithms lists the algorithm values accepted by the
// --encryption-algorithm flag.
var WriterEncryptionAlgorithms = []string{
	writerEncryptionAlgorithmAESGCMV1,
	writerEncryptionAlgorithmAESGCMCTRV1,
}

// WriteOption includes options for write operation
type WriteOption struct {
	BinaryMinMaxTruncateLength int               `name:"binary-min-max-truncate-length" help:"Target byte limit for binary and string min/max statistics and column-index bounds; 0 disables truncation." default:"0"`
	CompressionCodec           string            `short:"z" name:"compression" help:"compression codec (UNCOMPRESSED/SNAPPY/GZIP/LZ4/LZ4_RAW/ZSTD/BROTLI)" default:"SNAPPY"`
	CompressionLevel           []string          `help:"Compression level setting." placeholder:"CODEC=LEVEL"`
	DataPageVersion            int32             `help:"Data page version (1 or 2). Use 1 for legacy DATA_PAGE format." enum:"1,2" default:"2"`
	EncryptAllColumns          bool              `name:"encrypt-all-columns" group:"Encryption" help:"encrypt every leaf column. Columns not listed in --writer-column-key use --writer-footer-key. Default: false (only columns listed in --writer-column-key are encrypted)." default:"false"`
	EncryptionAlgorithm        string            `name:"encryption-algorithm" group:"Encryption" help:"encryption algorithm used when --writer-footer-key is set. AES-GCM-V1 authenticates every module; AES-GCM-CTR-V1 uses AES-CTR for page bodies (lower overhead, page body tampering not detected). Has no effect without --writer-footer-key." enum:"${writer_encryption_algorithms}" default:"AES-GCM-V1"`
	FieldDelimiter             string            `kong:"-"`
	MaxDictionarySize          int64             `name:"max-dictionary-size" help:"Maximum encoded dictionary value bytes per column and row group; 0 uses the writer default." default:"0"`
	PageSize                   int64             `help:"Page size in bytes." default:"1048576"`
	PlaintextFooter            bool              `name:"plaintext-footer" group:"Encryption" help:"write a PAR1 file with a plaintext footer signed by --writer-footer-key instead of an encrypted PARE footer. Without --encrypt-all-columns or --writer-column-key the footer is signed for integrity only (columns remain plaintext)." default:"false"`
	RowGroupSize               int64             `help:"Row group size in bytes." default:"134217728"`
	ValueMode                  parquet.ValueMode `kong:"-"`
	WriteCRC                   bool              `name:"write-crc" help:"write CRC32 checksums into data and dictionary page headers. Default: false." default:"false"`
	EnforceUTF8                bool              `name:"enforce-utf8" help:"reject invalid UTF-8 in STRING/UTF8/JSON/ENUM values when reading JSON or CSV input. Default: false." default:"false"`
	WriterFooterKey            *string           `name:"writer-footer-key" xor:"wkey-fk-fke,wkey-fk-ape,wkey-fk-cke" group:"Encryption" help:"base64-encoded AES-128/192/256 key. Encrypts the footer; also used for columns marked '=@footer-key' and for unlisted columns when --encrypt-all-columns is set. With --plaintext-footer the key signs the footer instead of encrypting it."`
	WriterColumnKeys           []string          `name:"writer-column-key" xor:"wkey-ck-fke,wkey-ck-ape,wkey-ck-cke" group:"Encryption" help:"per-column encryption directive 'column.path=VALUE'; repeatable. column.path is the file-schema path of a leaf column without the schema root (e.g. Parent.Child, not parquet_go_root.Parent.Child), separated by --field-delimiter. VALUE is a base64-encoded AES key, or the literal '@footer-key' to encrypt the column with --writer-footer-key. Columns not listed are plaintext unless --encrypt-all-columns is set." placeholder:"column.path=base64key"`
	WriterAADPrefix            *string           `name:"writer-aad-prefix" xor:"wkey-ap-fke,wkey-ap-ape,wkey-ap-cke" group:"Encryption" help:"base64-encoded AAD prefix bound into every encrypted module, typically naming the file's identity. Stored in the file unless --writer-supply-aad-prefix is set. Requires --writer-footer-key."`
	WriterAADPrefixEnv         *string           `name:"writer-aad-prefix-env" xor:"wkey-fk-ape,wkey-ap-ape,wkey-ck-ape" group:"Encryption" help:"name of an environment variable holding the base64 AAD prefix. Cannot be combined with plain writer key flags or --writer-key-file."`
	WriterSupplyAADPrefix      bool              `name:"writer-supply-aad-prefix" group:"Encryption" help:"leave the AAD prefix out of the file, so readers must pass it with --aad-prefix. Requires an AAD prefix." default:"false"`
	WriterFooterKeyEnv         *string           `name:"writer-footer-key-env" xor:"wkey-fk-fke,wkey-ap-fke,wkey-ck-fke" group:"Encryption" help:"name of an environment variable holding the base64 footer key. Cannot be combined with plain writer key flags or --writer-key-file."`
	WriterColumnKeyEnvs        []string          `name:"writer-column-key-env" xor:"wkey-fk-cke,wkey-ap-cke,wkey-ck-cke" group:"Encryption" help:"per-column encryption key as 'column.path=ENV_NAME', where the environment variable holds the base64 key; repeatable; the variable may also hold '@footer-key'. Cannot be combined with plain writer key flags or --writer-key-file." placeholder:"column.path=ENV_NAME"`
	WriterKeyFile              *string           `name:"writer-key-file" xor:"wkey-fk-fke,wkey-fk-ape,wkey-fk-cke,wkey-ap-fke,wkey-ap-ape,wkey-ap-cke,wkey-ck-fke,wkey-ck-ape,wkey-ck-cke" group:"Encryption" help:"path to a JSON file containing encryption keys ({footer_key, aad_prefix, column_keys}); a '_env' variant of each field names an environment variable holding the value instead. Cannot be combined with plain writer key flags or -env writer key flags. Recommend chmod 600 on the file."`
}

func newLocalWriter(_ context.Context, u *url.URL) (io.WriteCloser, error) {
	fileWriter, err := os.Create(u.Path)
	if err != nil {
		return nil, fmt.Errorf("failed to open local file [%s]: %w", u.Path, err)
	}
	return fileWriter, nil
}

func newAWSS3Writer(ctx context.Context, u *url.URL) (io.WriteCloser, error) {
	s3Client, err := getS3Client(ctx, u.Host, false, false)
	if err != nil {
		return nil, err
	}

	fileWriter, err := pqs3.NewWriter(ctx, u.Host, strings.TrimLeft(u.Path, "/"),
		pqs3.WithWriteClient(s3Client), pqs3.WithTransferManagerOptions(s3UploadOptions...))
	if err != nil {
		return nil, fmt.Errorf("failed to open S3 object [%s]: %w", u.String(), err)
	}
	return fileWriter, nil
}

func newGoogleCloudStorageWriter(ctx context.Context, u *url.URL) (io.WriteCloser, error) {
	fileWriter, err := gcs.NewWriter(ctx, u.Host, strings.TrimLeft(u.Path, "/"))
	if err != nil {
		return nil, fmt.Errorf("failed to open GCS object [%s]: %w", u.String(), err)
	}
	return fileWriter, nil
}

func newAzureStorageBlobWriter(ctx context.Context, u *url.URL) (io.WriteCloser, error) {
	// write operation cannot be with anonymous access
	azURL, cred, err := azureAccessDetail(*u, false, "")
	if err != nil {
		return nil, err
	}

	fileWriter, err := pqazblob.NewWriter(ctx, azURL, azureBlobOptions(cred)...)
	if err != nil {
		return nil, fmt.Errorf("failed to open Azure blob object [%s]: %w", u.String(), err)
	}
	return fileWriter, nil
}

func newHTTPWriter(_ context.Context, u *url.URL) (io.WriteCloser, error) {
	return nil, fmt.Errorf("writing to [%s] endpoint is not currently supported", u.Scheme)
}

type writerBackend struct {
	open      func(context.Context, *url.URL) (io.WriteCloser, error)
	streaming bool // commits on Close, so a failed write must cancel the upload first
}

func NewParquetFileWriter(ctx context.Context, uri string) (io.WriteCloser, error) {
	backends := map[string]writerBackend{
		schemeLocal:                 {open: newLocalWriter},
		schemeAWSS3:                 {open: newAWSS3Writer, streaming: true},
		schemeGoogleCloudStorage:    {open: newGoogleCloudStorageWriter, streaming: true},
		schemeAzureStorageBlob:      {open: newAzureStorageBlobWriter, streaming: true},
		schemeAzureStorageBlobAlias: {open: newAzureStorageBlobWriter, streaming: true},
		schemeAzureDataLake:         {open: newAzureStorageBlobWriter, streaming: true},
		schemeAzureDataLakeAlias:    {open: newAzureStorageBlobWriter, streaming: true},
		schemeAzureShorthand:        {open: newAzureStorageBlobWriter, streaming: true},
		schemeHTTP:                  {open: newHTTPWriter},
		schemeHTTPS:                 {open: newHTTPWriter},
		schemeHDFS:                  {open: newHDFSWriter},
	}

	u, err := parseURI(uri)
	if err != nil {
		return nil, err
	}
	backend, found := backends[u.Scheme]
	if !found {
		return nil, fmt.Errorf("unknown location scheme [%s]", u.Scheme)
	}
	if !backend.streaming {
		return backend.open(ctx, u)
	}
	uploadCtx, cancel := context.WithCancel(ctx)
	fileWriter, err := backend.open(uploadCtx, u)
	if err != nil {
		cancel()
		return nil, err
	}
	return &abortWriter{WriteCloser: fileWriter, cancel: cancel}, nil
}

func NewCSVWriter(ctx context.Context, uri string, opt WriteOption, schema []string) (*CSVWriter, error) {
	opt, err := applyWriterKeyFileOption(opt)
	if err != nil {
		return nil, err
	}

	fileWriter, err := NewParquetFileWriter(ctx, uri)
	if err != nil {
		return nil, err
	}

	columnKeys, err := parseWriterColumnKeys(opt.WriterColumnKeys, opt.FieldDelimiter)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	opts, err := writerOpts(opt, columnKeys)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	encOpts, err := writerColumnEncryptionSchemaOpts(opt, columnKeys, func() (*parquet.SchemaHandler, error) {
		return parquet.NewSchemaHandlerFromMetadata(schema)
	}, "create schema from metadata")
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	opts = append(opts, encOpts...)
	pw, err := parquet.NewCSVWriter(ctx, schema, fileWriter, opts...)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	return &CSVWriter{CSVWriter: pw, output: output{fileWriter}}, nil
}

func NewJSONWriter(ctx context.Context, uri string, opt WriteOption, schema string) (*JSONWriter, error) {
	opt, err := applyWriterKeyFileOption(opt)
	if err != nil {
		return nil, err
	}

	fileWriter, err := NewParquetFileWriter(ctx, uri)
	if err != nil {
		return nil, err
	}

	columnKeys, err := parseWriterColumnKeys(opt.WriterColumnKeys, opt.FieldDelimiter)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	opts, err := writerOpts(opt, columnKeys)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	encOpts, err := writerColumnEncryptionSchemaOpts(opt, columnKeys, func() (*parquet.SchemaHandler, error) {
		return parquet.NewSchemaHandlerFromJSON(schema)
	}, "create schema from JSON")
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	opts = append(opts, encOpts...)
	pw, err := parquet.NewJSONWriter(ctx, schema, fileWriter, opts...)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	return &JSONWriter{JSONWriter: pw, output: output{fileWriter}}, nil
}

func NewGenericWriter(ctx context.Context, uri string, opt WriteOption, schema string) (*GenericWriter, error) {
	opt, err := applyWriterKeyFileOption(opt)
	if err != nil {
		return nil, err
	}

	fileWriter, err := NewParquetFileWriter(ctx, uri)
	if err != nil {
		return nil, err
	}

	columnKeys, err := parseWriterColumnKeys(opt.WriterColumnKeys, opt.FieldDelimiter)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	opts, err := writerOpts(opt, columnKeys)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	encOpts, err := writerColumnEncryptionSchemaOpts(opt, columnKeys, func() (*parquet.SchemaHandler, error) {
		return parquet.NewSchemaHandlerFromJSON(schema)
	}, "create schema from JSON")
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	opts = append(opts, encOpts...)
	opts = append(opts, parquet.WithSchema(schema))
	pw, err := parquet.NewWriter[any](ctx, fileWriter, opts...)
	if err != nil {
		abortFile(fileWriter)
		return nil, err
	}
	return &GenericWriter{Writer: pw, output: output{fileWriter}}, nil
}
